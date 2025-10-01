import os, socket, struct, asyncio, numpy as np
from livekit import rtc

SAMPLE_RATE = 16000
CHANNELS = 1
FRAME_MS = 20
SAMPLES_PER_FRAME = SAMPLE_RATE * FRAME_MS // 1000
BYTES_PER_SAMPLE = 2
PAYLOAD_TYPE = 11
SSRC_TX = 0x12345678

RTP_SEND_HOST = "127.0.0.1"  # Asterisk listens here (local_port=4002)
RTP_SEND_PORT = 4002
RTP_RECV_HOST = "0.0.0.0"    # We receive from Asterisk (remote_port=4000)
RTP_RECV_PORT = 4000

LIVEKIT_URL = os.getenv("LIVEKIT_URL")
LIVEKIT_TOKEN = os.getenv("LIVEKIT_TOKEN")
ROOM_NAME = os.getenv("ROOM_NAME", "pbx-bridge")
PUB_TRACK_NAME = os.getenv("PUB_TRACK_NAME", "from-asterisk")
SUB_TRACK_NAME = os.getenv("SUB_TRACK_NAME", "from-livekit")

def pack_rtp(seq, timestamp, ssrc, payload):
    header = struct.pack("!BBHII", 0x80, PAYLOAD_TYPE & 0x7F, seq & 0xFFFF, timestamp & 0xFFFFFFFF, ssrc & 0xFFFFFFFF)
    return header + payload

def unpack_rtp(pkt):
    if len(pkt) < 12:
        return (None, None)
    seq = struct.unpack("!H", pkt[2:4])[0]
    ts  = struct.unpack("!I", pkt[4:8])[0]
    ssrc= struct.unpack("!I", pkt[8:12])[0]
    payload = pkt[12:]
    return (seq, ts, ssrc), payload

async def udp_recv_task(audio_src: rtc.AudioSource):
    loop = asyncio.get_running_loop()
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((RTP_RECV_HOST, RTP_RECV_PORT))
    sock.setblocking(False)
    while True:
        data, _ = await loop.sock_recvfrom(sock, 2048)
        hdr, payload = unpack_rtp(data)
        if hdr is None:
            continue
        if len(payload) != SAMPLES_PER_FRAME * BYTES_PER_SAMPLE:
            continue
        pcm = np.frombuffer(payload, dtype=np.int16)
        frame = rtc.AudioFrame.from_pcm(pcm, SAMPLE_RATE, CHANNELS)
        await audio_src.capture_frame(frame)

async def udp_send_task(track_stream: rtc.AudioStream):
    loop = asyncio.get_running_loop()
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setblocking(False)
    seq = 0
    ts  = 0
    ts_inc = SAMPLES_PER_FRAME
    async for frame in track_stream:
        pcm_mono = frame.to_pcm(sample_rate=SAMPLE_RATE, num_channels=CHANNELS)
        pcm_i16 = np.clip(pcm_mono * 32767.0, -32768, 32767).astype(np.int16)
        payload = pcm_i16.tobytes()
        pkt = pack_rtp(seq, ts, SSRC_TX, payload)
        await loop.sock_sendto(sock, pkt, (RTP_SEND_HOST, RTP_SEND_PORT))
        seq = (seq + 1) & 0xFFFF
        ts  = (ts + ts_inc) & 0xFFFFFFFF

async def main():
    assert LIVEKIT_URL and LIVEKIT_TOKEN, "Set LIVEKIT_URL & LIVEKIT_TOKEN"

    # اتصال به روم با AutoSubscribe غیرفعال
    room: rtc.Room = await rtc.connect(
        LIVEKIT_URL, LIVEKIT_TOKEN, auto_subscribe=rtc.AutoSubscribe.NONE
    )

    # منبع صوت برای publish کردن صدای Asterisk به LiveKit
    audio_src = rtc.AudioSource(sample_rate=SAMPLE_RATE, num_channels=CHANNELS)
    room.local_participant.publish_audio_track(audio_src, name=PUB_TRACK_NAME)

    # وقتی یک ترک صوتی سابسکرایب شد، استریم بگیر و به Asterisk RTP بفرست
    async def on_track_subscribed(publication: rtc.RemoteTrackPublication, track: rtc.Track):
        if publication.kind == rtc.TrackKind.KIND_AUDIO:
            stream = rtc.AudioStream(track)  # در livekit.rtc موجود است
            asyncio.create_task(udp_send_task(stream))

    @room.on("track_subscribed")
    def _track_subscribed(participant, publication, track):
        asyncio.create_task(on_track_subscribed(publication, track))

    # دریافت RTP از Asterisk و ارسال به Room
    asyncio.create_task(udp_recv_task(audio_src))

    print("Bridge up: Asterisk <-> LiveKit")
    while True:
        await asyncio.sleep(1)

if __name__ == "__main__":
    asyncio.run(main())