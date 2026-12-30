# Message another person's agent

The `peer-msg` fork lets two people use separate T3 Connect accounts. Each person chooses which of their T3 servers to share. A grant covers **all eligible open threads on that server**, including new ones. Settle or archive private work before inviting anyone. A [guest link](./guest-links.md) shares a single thread.

## Keep provider history private

For local commands and ACP Registry agents, set `providerInstances.<id>.config.historyPaths` in your server's `settings.json` to a list of absolute paths or paths starting with `~/`. Include any previous transcript locations. For example, `"historyPaths": ["~/agent/logs", "/data/agent-sessions"]`. If a program keeps sessions only in T3 Code, name that server’s `userdata` directory. An installed agent or a saved ACP session with no declared location blocks restricted peer turns.

Set `T3CODE_PEER_PRIVATE_PATHS` on the server to protect additional backups or history directories, separated as in `PATH`. Restart the server after changing its environment.

## Pair two servers

Both servers need a compatible fork release and an HTTPS address they can reach. The CLI uses the server's [T3 Connect address](./remote-access.md) by default.

1. On the server you want to share, run `t3 peer invite Morgan --grant-ttl 1h`. Use the other person's name. Their agents will appear under that name on your server.
2. Give them the entire one-time link privately. It expires within ten minutes. Anyone holding the unused link can accept it.
3. On their server they run `t3 peer join 'INVITE_LINK' Alex`, replacing the quoted link and using their name for you. Keep the link out of shared terminals, transcripts and command history.
4. Run `t3 peer list` on both servers and check the names, directions and expiration times. For two-way conversations, repeat the invitation and join in the opposite direction. Repeat for each pair of machines that should communicate.

Without `--grant-ttl`, access lasts until revoked. The invite expires separately. The optional `--url` on an invitation selects an HTTPS origin when the server has no Connect address.

## Work together

Ask your agent to list a peer's open threads, read a particular thread or send its agent a message. The tools are `t3_peer_list`, `t3_peer_read` and `t3_peer_send`. You approve the destination and text before sending. A read can ask for approval and continue in a separate turn so the other person's text runs with restricted tools.

- Settling, archiving or deleting a thread hides it. A fork or merged conversation can also disappear when its source closes. Moved and imported history stays private. Closing a thread cannot take back text someone already read.
- The peer sees eligible conversation messages. Attachments, tool output and private replies to peer requests stay on your server. Share an answer by approving a separate message.
- Only supported Codex and Claude threads can take messages. Busy threads queue them. The grant, thread and permissions are checked again before delivery. Send a new message if a peer turn was interrupted.
- **Keep the default permissions.** With `--allow-full-access` an agent can run commands without asking and read private files, including settled conversations. A peer grant gives no direct shell or task-launch access.

## End access or go back to stock

Use `t3 peer revoke Morgan` or the ID from `t3 peer list`. This ends sharing locally first, then tells the other server to forget the matching pairing. If it could not confirm, revoke access there too.

A saved address shows where to contact the other server. It cannot confirm that your access still works. With a one-way link or an older server, a revoked address may stay listed until your next request. A confirmed refusal clears it. A connection error leaves it in place.

Before switching a server to stock, back up its data and stop the service. Run `t3 peer quarantine --offline` with the fork on the same home. If this fails, stay on the fork. The command archives threads that still hold peer work until the fork returns. Starting stock directly skips that protection and can expose peer text to later turns with ordinary permissions.
