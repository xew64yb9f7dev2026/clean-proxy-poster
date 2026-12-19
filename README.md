# CleanProxyShare cloud poster
Runs hourly on GitHub Actions (cron :18 UTC), independent of any personal computer.
Each run: extracts fresh MTProto proxies from clean channels, really connects to
Telegram through each, picks the fastest working one; fetches ladder nodes and
really proxies traffic through sing-box, picks one working node; posts exactly
one proxy + one ladder node to @CleanProxyShare.
Secrets required: TG_API_ID, TG_API_HASH, TG_SESSION_B64.
