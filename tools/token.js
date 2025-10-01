// token.js
const { AccessToken } = require("livekit-server-sdk");

const {
  LK_API_KEY = "APIecCXbrLcAGJB",
  LK_API_SECRET = "VQpfi54HlPla7YOpvgvybiBom92stEe3DxfALzlfzgHD",
  LK_ROOM = "pbx-bridge",
  LK_ID = "asterisk-bridge",
} = process.env;

if (!LK_API_KEY || !LK_API_SECRET) {
  console.error("ERROR: set LK_API_KEY and LK_API_SECRET environment variables first.");
  process.exit(1);
}

const at = new AccessToken(LK_API_KEY, LK_API_SECRET, { identity: LK_ID });
at.addGrant({
  room: LK_ROOM,
  roomJoin: true,
  canPublish: true,
  canSubscribe: true,
});

(async () => {
  // اگر toJwt رشته باشد هم resolve می‌شود؛ اگر Promise باشد هم await می‌شود.
  const jwt = await Promise.resolve(at.toJwt());
  console.log(jwt);
})().catch((e) => {
  console.error(e);
  process.exit(1);
});
