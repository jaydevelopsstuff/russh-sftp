# Russh SFTP

SFTP subsystem supported server and client for [Russh](https://github.com/warp-tech/russh) and more!

Crate can provide compatibility with anything that can provide the raw data stream in and out of the subsystem channel.\
Implemented according to [version 3 specifications](https://datatracker.ietf.org/doc/html/draft-ietf-secsh-filexfer-02) (most popular).

The main idea of the project is to provide an implementation for interacting with the protocol at any level.

## Performance

Median throughput over six runs against OpenSSH in Docker (tmpfs), using the same 128 MiB payload and transfer settings: AES-128-GCM, 16 concurrent requests and `TCP_NODELAY=true`. Connection setup is excluded. Uploads wait for acknowledgements and close.

`TCP_NODELAY` disables Nagle's algorithm, reducing delays for small SFTP requests. Enable it with `russh::client::Config { nodelay: true, ..Default::default() }`. Go enables it by default.

| Implementation | Upload (MiB/s) | Download (MiB/s) |
| --- | ---: | ---: |
| russh-sftp + russh 0.63.2 | 257.3 | 203.1 |
| Node.js ssh2 1.17.0 | 253.3 | 197.9 |
| Go pkg/sftp 1.13.10 | 255.3 | 197.4 |

## Examples

- [Client example](https://github.com/AspectUnk/russh-sftp/blob/master/examples/client.rs)
- [Simple server](https://github.com/AspectUnk/russh-sftp/blob/master/examples/server.rs)

## What's ready?

- [x] Basic packets
- [x] Extended packets
- [x] Simplification for file attributes
- [x] Client side
- [x] Client example
- [x] Server side
- [x] Simple server example
- [ ] Full server example
- [x] Extension support: `limits@openssh.com`, `hardlink@openssh.com`, `fsync@openssh.com`, `statvfs@openssh.com`, `expand-path@openssh.com`
- [ ] Unit tests
- [x] Workflow

## Adopters

- [kty](https://github.com/grampelberg/kty) - The terminal for Kubernetes.

## Some words

Thanks to [@Eugeny](https://github.com/Eugeny) (author of the [Russh](https://github.com/warp-tech/russh)) for his prompt help and finalization of Russh API

### Observing client session closure

`RawSftpSession::is_closed()` reports closed admission, and `closed().await`
observes it without sending requests or initiating shutdown. Multiple observers,
late subscribers and cancellation of an observer are supported. Pending and new
requests report the typed `client::error::Error::Closed` on local session closure
(`io::ErrorKind::NotConnected` when converted to an I/O error).

Closure is not proof that a remote mutation did not execute or that local cleanup
finished. Await the operation owners, and use `force_close().await` separately
when owned local teardown is required. These observers add no timeout, probe,
reconnect, background task, or per-payload bookkeeping.
