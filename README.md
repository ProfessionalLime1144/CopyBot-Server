# CopyBot Render wallet monitor

Use this folder as the root of a Git repository connected to the Render service you already created.

- Runtime — Node.js 22
- Build command — `npm ci --omit=dev`
- Start command — `npm start`
- Required environment variable — `ALLNODES_GRPC_TOKEN`, a dedicated Yellowstone token. Add it in Render's environment settings.
- Wallets — `wallets.json` contains 58 traced candidates outside the active pilot roster. Replace it or set `MONITOR_WALLETS` to a JSON array of 1–100 unique addresses.

The worker logs gRPC readiness and gaps. It logs candidate Pump.fun buys with a source signature, wallet, mint, and slot. The estimated SOL spend threshold can be set through `MONITOR_MIN_SOURCE_SOL`.

For a web service, set `MONITOR_HTTP=1` and use `/healthz` as the health check. A Render background worker needs no HTTP listener.

Optional forwarding uses `SIGNAL_WEBHOOK_URL` and `SIGNAL_WEBHOOK_SECRET` together. The receiver must verify the HMAC over `x-signal-time + "." + raw request body`, deduplicate `x-signal-id`, and independently verify the trade against the pilot's entry checks. The current droplet does not have that receiver configured. Leave both variables empty to log candidates locally.

This package contains no credentials, signing code, or order execution.
