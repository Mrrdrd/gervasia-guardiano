// Ascolto for the BOX-3 (Gabe, Dec 6): same as ascolto_udp.h but for the BOX
// microphone, which is mono. Packet = "GVB1" + uint32 frame counter + raw PCM
// (16 bit, 1 channel). Non blocking: if WiFi is busy the packet is dropped.
#pragma once
#include <cstring>
#include <vector>
#include "lwip/sockets.h"

namespace ascolto_box {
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
  std::memcpy(pkt, "GVB1", 4);
  while (left >= 2) {
    size_t n = left > 1400 ? 1400 : left;
    n -= n % 2;  // whole mono frames only
    std::memcpy(pkt + 4, &frames, 4);
    std::memcpy(pkt + 8, p, n);
    ::sendto(sock, pkt, 8 + n, 0, (struct sockaddr *) &dst, sizeof(dst));
    frames += n / 2;
    p += n;
    left -= n;
  }
}
}  // namespace ascolto_box
