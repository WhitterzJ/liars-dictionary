# The Liars' Dictionary

A bluffing party game. Everyone joins on their own phone by scanning a code, types a false answer to something real but baffling, then tries to spot the truth.

- `index.html` is the whole game. `one/` is the version for one phone passed round. `src/` holds the readable multi-phone code that is built into `index.html`.
- There is no server. Every phone keeps a full copy of the game, and changes travel through three free public MQTT relays, encrypted with a key that is only in the invite link.
- `test/live.js` plays a short game between three browsers over the real relays. Run it from the Actions tab.

Crowd and laugh recordings are CC0 clips from the ESC-50 dataset. The join code uses qrcode-generator (MIT).
