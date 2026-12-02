# connections

Connect services to a Plexus application while it runs.

| method | what it does |
| -- | -- |
| `connect` | dial a service and serve it at a name |
| `accept` | let a service dial in, if its key and interface match |
| `replace` | dial another service and put it at a connected name |
| `remove` | stop serving a connected service |
| `list` | show each service and its state |

Every method needs a grant: `list` is the viewer's, the rest the operator's.
With no grant policy on the server, nobody can call any of them.

**Connecting a service lets nobody use it.** Each call is passed on as its
caller's, and the service decides. It must trust this application's key to
forward each method (`Server::trust_forwarder`), and the method must declare a
grant. A method with no grant can't be reached this way.

**An interface** is an IR. A service fits when it has each method with the same
parameters, answer and failure. Extra methods are fine. A service that dials in
is checked each time, and can call nothing in the application.

## Try it

Build the examples, then make a key for each party:

```sh
cargo build --examples
W=target/debug/examples/worker          # under CARGO_TARGET_DIR if it is set
umask 077
for n in home ada kiln; do openssl rand -out $n.key 32; $W principal $n.key > $n.pub; done
$W interface > kiln.ir
```

Start the application and a kiln that listens, each in its own terminal:

```sh
target/debug/examples/home home.key $(cat ada.pub) 127.0.0.1:29781 127.0.0.1:29782
$W listen kiln.key $(cat home.pub) $(cat ada.pub) 127.0.0.1:29783
```

Connect it, use it, and let it go:

```sh
ax() { axon --key-file ada.key --server-key $(cat home.pub) wss://127.0.0.1:29781/ "$@"; }
ax connections connect --name kiln --url wss://127.0.0.1:29783/ --key $(cat kiln.pub)
ax kiln heat --cone 6
ax connections remove --name kiln
```

Now stop the listening kiln and have it dial in instead:

```sh
ax connections accept --name kiln --key $(cat kiln.pub) --interface @kiln.ir
$W dial kiln.key $(cat home.pub) $(cat ada.pub) wss://127.0.0.1:29782/   # its own terminal
ax connections list
ax kiln heat --cone 6
```

## Not built

- Connections are forgotten when the application restarts.
- A dialed service that drops stays `down` until `replace`. A service that
  dials in with `offer` reconnects itself.
- A connection that goes silent without closing still shows as `up`.
- A child inside a parent (`studio.kiln`) can't be changed, nor an interface
  with children checked.
