# loadgen

A synthetic multiplayer load generator (`players.mjs`, Node >= 22, no dependencies) and a GitHub Actions workflow that
runs it from many runners at once, each with its own address, for load-testing your own relay / signalling servers.
Simulated players form matches, hold relay links in pairs (`/r/<pair>?s=a|b`) and a signalling socket each, and send
game-like traffic; each runner prints a 10 s series (links, messages/s, latency) and a SUMMARY line.

Start it from the Actions tab (workflow "load") with your server URLs. Only point it at servers you run.
