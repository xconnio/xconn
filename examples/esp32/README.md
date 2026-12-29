# ESP32 example

This firmware runs the [portable client](../../crates/xconn/README.md#without-the-standard-library)
on an ESP32 over Wi-Fi. It joins an XConn router over RawSocket with MessagePack and Cryptosign,
publishes a reading every five seconds and logs the events it receives. When Wi-Fi or the router
goes away, it reconnects, waiting 1 second at first and up to 30 seconds between attempts. The
wait starts over at 1 second only once the firmware has joined and subscribed.

## Hardware and toolchain

Tested on an ESP32-D0WD-V3 (revision 3.1) development board with 4 MB of flash, using:

| Tool | Version |
| --- | --- |
| Xtensa Rust toolchain from [espup](https://github.com/esp-rs/espup) | 1.90.0.0, named `esp-1.90` |
| [espflash](https://github.com/esp-rs/espflash) | 4.1.0 |
| `esp-hal`, `esp-radio`, `esp-rtos` | 1.0.0, 0.17.0, 0.2.0 |

Install the toolchain and espflash once:

```sh
cargo install espup --locked
espup install --toolchain-version 1.90.0.0 --name esp-1.90
cargo install espflash@4.1.0 --locked
```

`espup` writes `~/export-esp.sh`. Load it in each shell that builds the firmware:

```sh
. ~/export-esp.sh
```

`rust-toolchain.toml` selects `esp-1.90`, and `Cargo.lock` pins the crates. On the board above,
firmware built with the Rust 1.100 Xtensa toolchain printed nothing after the bootloader, and
espflash 4.7 installed a bootloader after which the firmware's log was unreadable.

The ESP32-C3 needs a different target, chip features and toolchain; this example has not been
tested on it.

## Set up the router

The firmware logs in as `esp32`, and a laptop logs in as `laptop` to talk to it. Create a key pair
for each:

```sh
xconn keygen --output-file esp32
xconn keygen --output-file laptop
```

Each command writes the private key to the named file and the public key to the same name with
`.pub`. Keep the private keys out of source control.

Save this as `xconn/xconn.yaml`, with the contents of `esp32.pub` and `laptop.pub` in place of the
placeholders:

```yaml title="xconn/xconn.yaml"
version: '1'

listen:
  rawsocket: 0.0.0.0:8080
  websocket: 0.0.0.0:8080

realms:
  realm1:
    roles:
      device:
        - uri: example.esp32.
          allow: [publish, subscribe]
    users:
      - authid: esp32
        role: device
        authorized_keys: [<public key from esp32.pub>]
      - authid: laptop
        role: device
        authorized_keys: [<public key from laptop.pub>]
```

Start the router with `xconn serve`. The ESP32 connects to port 8080 over the network, so a
firewall on the router's machine must allow it.

## Build and flash

The firmware reads its settings when it is built, from these environment variables:

| Variable | Value |
| --- | --- |
| `WIFI_SSID`, `WIFI_PASSWORD` | The WPA2 network to join. |
| `XCONN_ROUTER` | The router's IPv4 address and RawSocket port, such as `192.168.0.10:8080`. |
| `XCONN_PRIVATE_KEY` | The device's private key, the contents of `esp32`. |
| `XCONN_REALM`, `XCONN_AUTHID` | Optional. They default to `realm1` and `esp32`. |

They end up in the firmware image, so keep the image as private as the key. Connect the board
over USB and run this from `examples/esp32`:

```sh
export WIFI_SSID=<network> WIFI_PASSWORD=<password>
export XCONN_ROUTER=<router address>:8080 XCONN_PRIVATE_KEY=$(cat esp32)
cargo run --release
```

`cargo run` flashes the board with espflash and shows its log. The firmware prints:

```text
INFO - Wi-Fi connected to <network>
INFO - IP address 192.168.0.20/24
INFO - Connected to 192.168.0.10:8080
INFO - Joined realm1 as esp32 with cryptosign
INFO - Heap: 47900 bytes used, peak 51356
INFO - Published reading 1
```

## Talk to the device

In one terminal on the laptop, follow the readings. Each one carries a count and the heap bytes in
use:

```sh
xconn subscribe example.esp32.readings --url ws://localhost:8080 --authid laptop --private-key-file laptop
```

In another, send the device an event:

```sh
xconn publish example.esp32.commands hello --url ws://localhost:8080 --authid laptop --private-key-file laptop
```

The device logs `Event: Some([Str("hello")])`. Stop the router and start it again, and the device
logs `Session ended`, retries and joins again.

## Other serializers and authentication

Cargo features choose the serializer and authentication. The default is `msgpack,cryptosign`. To
use CBOR with Ticket, build with:

```sh
cargo run --release --no-default-features --features cbor
```

Without `cryptosign`, the firmware authenticates with Ticket: set `XCONN_TICKET` in place of
`XCONN_PRIVATE_KEY`, and give the `esp32` user a `ticket:` in the router configuration. The
serializers are `msgpack`, `cbor` and `json`.

## Measured sizes

Each variant is compared with a baseline that joins Wi-Fi and opens a TCP connection to the router
without the client. Flash is what the image stores: code, read-only data and the initial values of
writable data. Static RAM is the writable data and zero-initialized sections; the stack and the
heap, which take the rest of RAM, are left out.

| Features | Flash KiB | More than baseline | Static RAM bytes | More than baseline |
| --- | ---: | ---: | ---: | ---: |
| baseline | 495.3 | | 30,192 | |
| `msgpack,cryptosign` | 774.6 | 279.3 | 32,800 | 2,608 |
| `msgpack` | 656.8 | 161.6 | 32,752 | 2,560 |
| `cbor,cryptosign` | 789.8 | 294.6 | 33,352 | 3,160 |
| `cbor` | 672.3 | 177.1 | 33,304 | 3,112 |
| `json,cryptosign` | 785.7 | 290.5 | 32,840 | 2,648 |
| `json` | 667.9 | 172.7 | 32,792 | 2,600 |

KiB is 1,024 bytes. Cryptosign adds about 118 KiB, mostly Ed25519; the serializers differ by
about 15 KiB.

To reproduce the table, run `examples/esp32/build.sh` in a shell with `~/export-esp.sh` loaded.
It builds every variant with placeholder settings, writes them to
`target/esp32/xtensa-esp32-none-elf/<features>.elf` and prints the sizes, which it also saves as
`target/esp32/sizes.json`. Python 3 reads the sections with
[the bare-metal benchmark's script](../../benchmarks/bare-metal/measure.py).

The firmware logs its heap use after joining and after each session. The heap is 98,768 bytes and
also holds the Wi-Fi driver's buffers, so the baseline uses some of it too. These numbers come from
one minute on the board above, publishing every five seconds with the router's default settings,
then stopping the router:

| Features | In use while connected | Peak | Peak more than baseline |
| --- | ---: | ---: | ---: |
| baseline | 46,392 | 48,080 | |
| `msgpack,cryptosign` | 47,892 | 51,348 | 3,268 |
| `msgpack` | 47,912 | 50,540 | 2,460 |
| `cbor,cryptosign` | 47,844 | 51,300 | 3,220 |
| `cbor` | 47,840 | 50,540 | 2,460 |
| `json,cryptosign` | 47,844 | 51,300 | 3,220 |
| `json` | 47,912 | 50,612 | 2,532 |

All figures are in bytes. A joined session takes about 1.5 KB, and joining with Cryptosign briefly
takes about 0.8 KB more than with Ticket. The serializers make almost no difference. The peak also
depends on the Wi-Fi traffic, and a lossy link raises it by several kilobytes.

## Troubleshooting

- **The log is unreadable after the bootloader's output.** Run `espflash monitor` again. It
  resets the board, which then starts with a readable log.
- **Sessions keep ending with `Io(ConnectionReset)`, or the router logs that the device stopped
  answering pings.** The Wi-Fi link is dropping packets. Ping the address the firmware logs from
  the router's machine: on one access point where this happened, more than 40% of pings were
  lost, while another access point lost few and kept the session up. The firmware reconnects
  each time, but a different access point or channel is the fix.
