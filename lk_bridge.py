import os, socket, struct, asyncio, numpy as np
from livekit import rtc

SAMPLE_RATE = 16000
CHANNELS = 1
FRAME_MS = 20
SAMPLES_PER_FRAME = SAMPLE_RATE * FRAME_MS // 1000
BYTES_PER_SAMPLE = 2
PAYLOAD_TYPE = 11
SSRC_TX = 0x12345678

RTP_SEND_HOST = "127.0.0.1"   # Asterisk listens here (local_port=4002)
RTP_SEND_PORT = 4002
RTP_RECV_HOST = "0.0.0.0"     # We receive from Asterisk (remote_port=4000)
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

def make_local_audio_track(audio_src: rtc.AudioSource, name: str) -> rtc.LocalAudioTrack:
    """
    سازگار با نسخه‌های مختلف SDK:
    - LocalAudioTrack.create_from_source(src, name)
    - LocalAudioTrack.create_from_source(src)
    - LocalAudioTrack.create(src, name=...)
    - LocalAudioTrack.create(src)
    هر کدوم موجود بود همونو استفاده می‌کنیم.
    """
    LAT = rtc.LocalAudioTrack
    # حالت 1: create_from_source(src, name)
    if hasattr(LAT, "create_from_source"):
        try:
            return LAT.create_from_source(audio_src, name)  # جدیدترها: با name
        except TypeError:
            return LAT.create_from_source(audio_src)        # قدیمی‌تر: بدون name
    # حالت 2: create(src, name=...)
    if hasattr(LAT, "create"):
        try:
            return LAT.create(audio_src, name=name)
        except TypeError:
            return LAT.create(audio_src)
    # اگر هیچ‌کدوم نبود، خطا با لیست متدها
    raise RuntimeError(f"LocalAudioTrack factory not found. Methods: {dir(LAT)}")

async def main():
    assert LIVEKIT_URL and LIVEKIT_TOKEN, "Set LIVEKIT_URL & LIVEKIT_TOKEN"

    # 1) ساخت Room
    room = rtc.Room()

    # 2) قبل از اتصال، هندلر ساب‌سکرایب را ثبت کن
    @room.on("track_subscribed")
    def _on_track_subscribed(participant, publication, track):
        # فقط ترک‌های صوتی ریموت را برای خروجی به Asterisk بگیر
        if isinstance(track, rtc.RemoteAudioTrack):
            stream = rtc.AudioStream(track)
            asyncio.create_task(udp_send_task(stream))

    # 3) اتصال به روم (AutoSubscribe خاموش)
    await room.connect(
        LIVEKIT_URL,
        LIVEKIT_TOKEN,
        options=rtc.RoomOptions(auto_subscribe=False),
    )

    # 4) پابلیش ترک صوتی از منبع RTP ورودی Asterisk (سازگار با نسخه‌های مختلف)
    audio_src = rtc.AudioSource(sample_rate=SAMPLE_RATE, num_channels=CHANNELS)
    local_audio_track = make_local_audio_track(audio_src, PUB_TRACK_NAME)
    # بعضی نسخه‌ها اسم را هنگام publish می‌گیرند:
    try:
        await room.local_participant.publish_track(local_audio_track, name=PUB_TRACK_NAME)
    except TypeError:
        await room.local_participant.publish_track(local_audio_track)

    # 5) دریافت RTP از Asterisk و تغذیه به AudioSource
    asyncio.create_task(udp_recv_task(audio_src))

    print("Bridge up: Asterisk <-> LiveKit")
    try:
        while True:
            await asyncio.sleep(1)
    finally:
        await room.disconnect()

if __name__ == "__main__":
    asyncio.run(main())