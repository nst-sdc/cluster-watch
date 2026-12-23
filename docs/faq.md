# Problems and answers

[← Back to the guide](index.md)

Not listed here? Ask in the [cluster Slack channel](https://app.slack.com/client/T09FPCZRNN4/C0CNLT1PWP5).
Include which cluster, what you ran, the full error, and the time it happened.

**The sign-in code didn't arrive.**
Wait a minute and check spam. Press *Use another address* and send a new code. Still nothing? Ask on Slack:
it usually means the cluster can't reach the mail server.

**The dashboard shows a Cloudflare error (1033, 530 or "Host Error").**
The cluster's link to the internet dropped. It usually comes back on its own within minutes. If it lasts longer, tell us on Slack.

**`ssh rishihood` says "Too many SSH connections open".**
Close old terminals or VS Code windows connected to the cluster, then try again.

**`ssh gpu.rishihood` is refused.**
You need an approved GPU request first. See [GPUs](gpu.md).

**My SSH session dropped for about 30 seconds.**
The dashboard was being updated or restarted. Your running work is not affected; just reconnect.

**`apt` or `pip` can't download anything.**
Try again in a minute. If it keeps failing, report it on Slack with the time.

**My installed programs are gone.**
Only `/data` is saved. See [Where to keep your data](data.md).

**My work was stopped.**
Either it was unused for 14 days (you got e-mails first), or the machine ran out of memory. Start it again from the dashboard.
