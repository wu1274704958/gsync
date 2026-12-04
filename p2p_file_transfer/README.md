# gsync P2P file transfer

Configure the gsync build with -DGSYNC_BUILD_FILE_TRANSFER=ON, then build the
gsync_file_transfer target. Windows uses the same PDCurses package as the mqas
example. Linux uses ncurses and its development headers. The SDK requires the
repository's existing dependencies and a BoringSSL build with external PSK.
Set -DSSL_PATH to the BoringSSL installation prefix when configuring CMake.
Run the executable beside the gsync and mqas runtime libraries, or install it
with the SDK.

Copy the three example TOML files as config.toml, lobby.toml, and peer.toml.
Give the peers different display names and download directories. Set the lobby
certificate fingerprint and use the ALPN values configured on the lobby and on
both peers. Port 0 gives each local lobby connection a separate UDP port.
Use the existing mqas lobby and optional Relay server configuration.

Run gsync_file_transfer config.toml. Each command ends with Enter.

- r lists lobby peers. c 2 requests a connection to peer 2.
- y and n accept and reject a connection or file offer.
- s <path> offers one file. Spaces in the path are accepted without quoting.
- x disconnects and keeps verified chunks. q exits.
- Reconnect and run the same send command to resume. Confirm the new offer on
  the receiver. The sender needs the original content and same chunk size.
- --batch takes the same commands on stdin and prints status changes.

Files first land in a hidden .gsync-* directory inside the preset download
directory. Each completed chunk carries its own SHA-256, so a later run can
discard corrupt chunks. The recipient checks the final file hash before it
publishes the result. Use a download directory on a filesystem that supports
hard links. The final path is created without overwriting an existing file.
The program handles one file per peer connection. Reconnect to start another.

Keep the peer example's bidirectional flow control windows on both sides
for sustained transfers. In Relay mode the SDK also caps the inner QUIC packet
size to the Relay socket's capacity.
The example disables QUIC pacing in the lobby and peer configurations; gsync's
Relay transport currently disables pacing on its outer connection as well.
