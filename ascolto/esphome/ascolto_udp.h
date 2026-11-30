// Ascolto (Gabe, Nov 29): rolling recorder for retraining "Ehi Gervasia".
// Sends microphone audio to the HP over UDP. Packet = "GVA1" + uint32 frame
// counter + raw PCM (16 bit, 2 channels). Non blocking: if WiFi is busy the
// packet is dropped, the audio task never waits.
#pragma once
#include <cstring>
#include <vector>
#include "lwip/sockets.h"

namespace ascolto {
static int sock = -1;
static struct sockaddr_in dst;
static uint32_t frames = 0;

inline void send(const std::vector<uint8_t> &x, const char *host, uint16_t port) {
  if (sock < 0) {
    sock = ::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    if (sock < 0) return;
    std::memset(&dst, 0, sizeof(dst));
    dst.sin_family = AF_INET;
    dst.sin_port = htons(port);
    dst.sin_addr.s_addr = inet_addr(host);
    int nb = 1;
    ::ioctl(sock, FIONBIO, &nb);
  }
  const uint8_t *p = x.data();
  size_t left = x.size();
  uint8_t pkt[8 + 1400];
  std::memcpy(pkt, "GVA1", 4);
  while (left >= 4) {
    size_t n = left > 1400 ? 1400 : left;
    n -= n % 4;  // whole stereo frames only
    std::memcpy(pkt + 4, &frames, 4);
    std::memcpy(pkt + 8, p, n);
    ::sendto(sock, pkt, 8 + n, 0, (struct sockaddr *) &dst, sizeof(dst));
    frames += n / 4;
    p += n;
    left -= n;
  }
}
}  // namespace ascolto
