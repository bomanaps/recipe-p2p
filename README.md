## Recipe for sharing, writing recipes among nodes

run `RUST_LOG=info cargo run` across 3 terminals

`ls p` to get get a list of our discovered peers

`ls r` to read recipes all recipes

`ls r <id>` to read recipe of the id passed in

`ls r all` triggers sending a request to the other peers and returns their recipes

