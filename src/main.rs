use std::collections::HashSet;
use std::error::Error;
use std::time::Duration;
use libp2p::{floodsub::{Floodsub, FloodsubEvent, Topic}, mdns, noise, SwarmBuilder, tcp, yamux, PeerId, Swarm, Multiaddr};
use libp2p::futures::channel::mpsc;
use libp2p::futures::channel::mpsc::UnboundedSender;
use libp2p::futures::StreamExt;
use libp2p::identity::Keypair;
use libp2p::multiaddr::Protocol;
use libp2p::swarm::{NetworkBehaviour, SwarmEvent};
use libp2p::swarm::dial_opts::DialOpts;
use log::{error, info};
use once_cell::sync::Lazy;
use serde::{Serialize, Deserialize};
use tokio::io::AsyncBufReadExt;

const STORAGE_FILE_PATH: &str = "./recipes.json";

type AppResult<T> = Result<T, Box<dyn Error + Send + Sync + 'static>>;
static KEYS: Lazy<Keypair> = Lazy::new(|| Keypair::generate_ed25519());
static PEER_ID: Lazy<PeerId> = Lazy::new(|| PeerId::from(KEYS.public()));
static TOPIC: Lazy<Topic> = Lazy::new(|| Topic::new("recipes"));  // Fixed: Removed incorrect generic and .into()

type Recipes = Vec<Recipe>;

#[derive(Debug, Serialize, Deserialize)]
struct Recipe {
    id: usize,
    name: String,
    ingredients: String,
    instructions: String,
    public: bool
}

#[derive(Debug, Serialize, Deserialize)]
enum ListMode {
    ALL,
    One(String),
}

#[derive(Debug, Serialize, Deserialize)]
struct ListRequest {
    mode: ListMode,
}

#[derive(Debug, Serialize, Deserialize)]
struct ListResponse {
    mode: ListMode,
    data: Recipes,
    receiver: String
}

#[derive(NetworkBehaviour)]
struct RecipeBehaviour {
    flood_sub: Floodsub,
    mdns: mdns::tokio::Behaviour
}

#[tokio::main]
async fn main() -> AppResult<()> {
    pretty_env_logger::init();

    info!("Peer Id: {}", PEER_ID.clone());
    let (response_sender, mut response_rcv) = mpsc::unbounded::<ListResponse>();  // Fixed: Use unbounded to prevent blocking

    let mut stdin = tokio::io::BufReader::new(tokio::io::stdin()).lines();

    let mut swarm = SwarmBuilder::with_existing_identity(KEYS.clone())
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            |key: &Keypair| noise::Config::new(key),
            || yamux::Config::default(),
        )?
        .with_behaviour(|_| -> AppResult<RecipeBehaviour>{
            let mut flood_sub = Floodsub::new(PEER_ID.clone());
            flood_sub.subscribe(TOPIC.clone());

            Ok(RecipeBehaviour {
                flood_sub,
                mdns: mdns::tokio::Behaviour::new(
                    mdns::Config {
                        ttl: Duration::from_secs(60),
                        query_interval: Duration::from_secs(5),
                        ..Default::default()
                    },
                    PEER_ID.clone(),
                )?,
            })
        })?
        .with_swarm_config(|cfg| cfg.with_idle_connection_timeout(Duration::from_secs(60)))
        .build();
    swarm.listen_on("/ip4/0.0.0.0/tcp/0".parse()?)?;  // Fixed: Added listen_on for networking
    info!("Listen on called");

    loop {
        tokio::select! {
            line = stdin.next_line() => {
                match line {
                    Ok(Some(line)) => {  // Fixed: Handle EOF gracefully
                        match line.as_str() {
                            "ls p" => handle_list_peers(&mut swarm).await,
                            cmd if cmd.starts_with("ls r") => handle_list_recipes(cmd, &mut swarm).await,
                            cmd if cmd.starts_with("create r") => handle_create_recipes(cmd).await,
                            cmd if cmd.starts_with("publish r") => handle_publish_recipes(cmd).await,
                            _ => error!("unhandled command"),
                        }
                    }
                    _ => {}
                }
            },
            response = response_rcv.next() => {
                if let Some(response) = response {
                    let json = serde_json::to_string(&response).expect("can jsonify response");
                    swarm.behaviour_mut().flood_sub.publish(TOPIC.clone(), json.into_bytes());
                }
            },
            event = swarm.select_next_some() => match event {
                SwarmEvent::Behaviour(RecipeBehaviourEvent::Mdns(mdns::Event::Discovered(list))) => {
                    let mut dialed = HashSet::new();
                    for (peer_id, addr) in list {
                        info!("mDNS discovered peer: {}", peer_id);
                        if !swarm.is_connected(&peer_id) && dialed.insert(peer_id.clone()) {
                            let mut addrs = Vec::new();
                            if let Some(lb) = loopback_addr(&addr) {
                                addrs.push(lb);
                            }
                            addrs.push(addr);
                            info!("Dialing {} via {} addresses", peer_id, addrs.len());
                            let opts = DialOpts::peer_id(peer_id).addresses(addrs).build();
                            if let Err(e) = swarm.dial(opts) {
                                error!("Failed to dial: {}", e);
                            }
                        }
                    }
                }
                SwarmEvent::Behaviour(RecipeBehaviourEvent::Mdns(mdns::Event::Expired(list))) => {
                    for (peer_id, _addr) in list {
                        info!("mDNS expired peer: {}", peer_id);
                    }
                }
                SwarmEvent::ConnectionEstablished { peer_id, .. } => {
                    info!("Connection established with: {}", peer_id);
                    swarm.behaviour_mut().flood_sub.add_node_to_partial_view(peer_id);
                }
                SwarmEvent::ConnectionClosed { peer_id, num_established, cause, .. } => {
                    info!("Connection closed with: {} (cause: {:?}, remaining: {})", peer_id, cause, num_established);
                    if num_established == 0 {
                        swarm.behaviour_mut().flood_sub.remove_node_from_partial_view(&peer_id);
                    }
                }
                SwarmEvent::OutgoingConnectionError { peer_id, error, .. } => {
                    error!("Outgoing connection error to {:?}: {}", peer_id, error);
                }
                SwarmEvent::IncomingConnectionError { error, .. } => {
                    error!("Incoming connection error: {}", error);
                }
                SwarmEvent::Behaviour(RecipeBehaviourEvent::FloodSub(msg)) => {
                    match msg {
                        FloodsubEvent::Subscribed { peer_id, topic} => {
                            info!("Subscribed to the FloodSub event message o from {:?} on topic {:?}", peer_id, topic)
                        }
                        FloodsubEvent::Unsubscribed { peer_id, topic } => {
                            info!("Subscribed to the FloodSub event message o from {:?} on topic {:?}", peer_id, topic)
                        }
                        FloodsubEvent::Message(received) => {
                            info!("Receieved Flodd sub message");
                            if let Ok(resp) = serde_json::from_slice::<ListResponse>(&received.data) {
                                if resp.receiver == PEER_ID.to_string() {
                                    info!("Response from {}:", received.source);
                                    resp.data.iter().for_each(|r| info!("{:?}", r))
                                }
                            } else if let Ok(req) = serde_json::from_slice::<ListRequest>(&received.data) {
                                println!("==== {:?}", req);
                                match req.mode {
                                    ListMode::ALL => {
                                        info!("Received ALL req: {:?} from {:?}", req, received.source);
                                        respond_with_public_recipes(
                                            response_sender.clone(),
                                            received.source.to_string(),
                                        );
                                    }
                                    ListMode::One(ref peer_id) => {
                                        if peer_id == &PEER_ID.to_string() {
                                            info!("Received req: {:?} from {:?}", req, received.source);
                                            respond_with_public_recipes(
                                                response_sender.clone(),
                                                received.source.to_string(),
                                            );
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                SwarmEvent::NewListenAddr { address, .. } => {
                    info!("Welcome! Listening on {:?}", address)
                }
                _ => ()
            }
        };
    }
}

async fn handle_list_recipes(cmd: &str, swarm: &mut Swarm<RecipeBehaviour>) {
    let rest = cmd.strip_prefix("ls r").map(str::trim);  // Fixed: Trim to handle spaces
    println!("ls r: {:?}", rest);
    match rest {
        Some("all") => {  // Fixed: Match "all" without space
            println!("entered all recipes");
            let req = ListRequest {
                mode: ListMode::ALL
            };
            let json = serde_json::to_string(&req).expect("can jsonify request");
            println!("{}", json);
            swarm.behaviour_mut().flood_sub.publish(TOPIC.clone(), json.into_bytes());
            println!("Done ")
        }
        Some(recipes_peer_id) => {
            println!("entered recipe with id");
            let req = ListRequest {
                mode: ListMode::One(recipes_peer_id.trim().to_owned()),
            };
            let json = serde_json::to_string(&req).expect("can jsonify request");
            swarm.behaviour_mut().flood_sub.publish(TOPIC.clone(), json.into_bytes());
        }
        _ => {
            match read_local_recipes().await {
                Ok(v) => {
                    info!("Local Recipes ({})", v.len());
                    v.iter().for_each(|r| info!("{:?}", r))
                }
                Err(e) => {
                    error!("error fetching local recipes: {}", e)
                }
            }
        }
    }
}

async fn handle_publish_recipes(cmd: &str) {
    if let Some(rest) =  cmd.strip_prefix("publish r"){
        match rest.trim().parse::<usize>(){
            Ok(id) => {
                if let Err(e) = publish_recipe(id).await {
                    info!("error publishing recipe with id {}, {}", id, e);
                } else { info!("Published Recipe with id: {}", id) }
            }
            Err(e) => error!("invalid id: {}, {}", rest.trim(), e),
        }
    }
}

async fn publish_recipe(id: usize) -> AppResult<()> {
    let mut local_recipes = read_local_recipes().await?;
    local_recipes
        .iter_mut()
        .filter(|recipe| recipe.id == id)
        .for_each(|recipe| recipe.public = true);

    write_local_recipes(&local_recipes).await?;
    Ok(())
}

async fn handle_create_recipes(cmd: &str) {
    if let Some(rest) = cmd.strip_prefix("create r") {
        let elements: Vec<&str> = rest.split(" | ").collect();
        if elements.len() < 3 {  // Fixed: Require 3 elements
            info!("too few arguments - Format: create r <name> | <ingredients> | <instructions>")
        } else {
            let name = elements.get(0).expect("name exists");
            let ingredients = elements.get(1).expect("ingredients is there");
            let instructions = elements.get(2).expect("instructions is there");

            if let Err(e) = create_new_recipe(name, ingredients, instructions).await {
                error!("error creating recipe: {}", e);
            };

        }
    }
}

async fn create_new_recipe(
    name: &str,
    ingredients: &str,
    instructions: &str
) -> AppResult<()> {
    let mut local_recipes = read_local_recipes().await?;
    let new_id = match local_recipes.iter().max_by_key(|recipe| recipe.id) {
        Some(v) => v.id + 1,
        None => 0
    };

    local_recipes.push(Recipe {
        id: new_id,
        name: name.to_owned(),
        ingredients: ingredients.to_owned(),
        instructions: instructions.to_owned(),
        public: false,
    });

    write_local_recipes(&local_recipes).await?;

    info!("Created recipe:");
    info!("name: {}", name);
    info!("ingredients: {}", ingredients);
    info!("instructions: {}", instructions);

    Ok(())
}

async fn handle_list_peers(swarm: &mut Swarm<RecipeBehaviour>) {
    info!("Discovered Peers:");
    let nodes = swarm.behaviour().mdns.discovered_nodes();
    let mut unique_peers = HashSet::new();

    for peer in nodes {
        unique_peers.insert(peer);
    }
    unique_peers.iter().for_each(|peer| info!("{}", peer));
}

async fn read_local_recipes() -> AppResult<Recipes> {
    let content = tokio::fs::read(STORAGE_FILE_PATH).await?;
    let result = serde_json::from_slice(&content)?;
    Ok(result)
}

async fn write_local_recipes(recipes: &Recipes) -> AppResult<()> {
    let json = serde_json::to_string(recipes)?;
    tokio::fs::write(STORAGE_FILE_PATH, json).await?;
    Ok(())
}

fn loopback_addr(addr: &Multiaddr) -> Option<Multiaddr> {
    let port = addr.iter().find_map(|p| {
        if let Protocol::Tcp(port) = p { Some(port) } else { None }
    })?;
    format!("/ip4/127.0.0.1/tcp/{}", port).parse().ok()
}

fn respond_with_public_recipes(sender: UnboundedSender<ListResponse>, receiver: String)  {  // Fixed: Use UnboundedSender
    tokio::spawn(async move {
        match read_local_recipes().await {
            Ok(recipes) => {
                let resp = ListResponse {
                    mode: ListMode::ALL,
                    receiver,
                    data: recipes.into_iter().filter(|r| r.public).collect(),
                };
                if let Err(e) = sender.unbounded_send(resp) {  // Fixed: Use unbounded_send
                    error!("error sending response via channel, {}", e);
                }
            }
            Err(e) => error!("error fetching local recipes to answer ALL request, {}", e),
        }
    });
}