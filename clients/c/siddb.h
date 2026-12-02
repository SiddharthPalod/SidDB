/*
 * siddb.h - Single-header zero-dependency C/C++ wrapper for SidDB (:9090).
 *
 * Usage in ONE .c/.cpp file:
 *   #define SIDDB_IMPLEMENTATION
 *   #include "siddb.h"
 *
 * On Windows, link with ws2_32.lib (e.g. #pragma comment(lib, "ws2_32.lib")).
 */
#ifndef SIDDB_H
#define SIDDB_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct SidDBClient SidDBClient;

SidDBClient *siddb_connect(const char *host, uint16_t port, const char *token, const char *ns);
void siddb_close(SidDBClient *c);
int siddb_ping(SidDBClient *c);
int siddb_put(SidDBClient *c, const char *key, const char *value);
/* Caller must free(*out_value) when return == 0 and *out_value != NULL. Returns 0 if ok (found or not), -1 on error. */
int siddb_get(SidDBClient *c, const char *key, char **out_value, int *out_found);
int siddb_del(SidDBClient *c, const char *key);

#ifdef __cplusplus
}
#endif

#ifdef SIDDB_IMPLEMENTATION

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#pragma comment(lib, "ws2_32.lib")
typedef SOCKET siddb_sock_t;
#define SIDDB_INV_SOCK INVALID_SOCKET
#define siddb_sock_close(s) closesocket(s)
#else
#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
typedef int siddb_sock_t;
#define SIDDB_INV_SOCK (-1)
#define siddb_sock_close(s) close(s)
#endif

struct SidDBClient {
    siddb_sock_t sock;
    uint32_t req_id;
    char ns[128];
};

static int siddb_send_all(siddb_sock_t s, const void *buf, size_t len) {
    const char *p = (const char *)buf;
    size_t sent = 0;
    while (sent < len) {
        int n = send(s, p + sent, (int)(len - sent), 0);
        if (n <= 0) return -1;
        sent += (size_t)n;
    }
    return 0;
}

static int siddb_recv_all(siddb_sock_t s, void *buf, size_t len) {
    char *p = (char *)buf;
    size_t got = 0;
    while (got < len) {
        int n = recv(s, p + got, (int)(len - got), 0);
        if (n <= 0) return -1;
        got += (size_t)n;
    }
    return 0;
}

static size_t siddb_json_escape(const char *src, char *dst, size_t cap) {
    size_t j = 0;
    for (size_t i = 0; src && src[i] && j + 2 < cap; ++i) {
        char ch = src[i];
        if (ch == '"' || ch == '\\') {
            dst[j++] = '\\';
            dst[j++] = ch;
        } else if (ch == '\n') {
            dst[j++] = '\\';
            dst[j++] = 'n';
        } else if (ch == '\r') {
            dst[j++] = '\\';
            dst[j++] = 'r';
        } else if (ch == '\t') {
            dst[j++] = '\\';
            dst[j++] = 't';
        } else {
            dst[j++] = ch;
        }
    }
    dst[j] = '\0';
    return j;
}

static int siddb_rpc(SidDBClient *c, uint8_t op, const char *json_body, uint8_t *out_op, char **out_body) {
    if (!c || c->sock == SIDDB_INV_SOCK) return -1;
    uint32_t len = (uint32_t)strlen(json_body);
    uint32_t rid = ++c->req_id;
    uint8_t hdr[12];
    hdr[0] = 'S';
    hdr[1] = 'D';
    hdr[2] = 1;
    hdr[3] = op;
    hdr[4] = (uint8_t)((rid >> 24) & 0xff);
    hdr[5] = (uint8_t)((rid >> 16) & 0xff);
    hdr[6] = (uint8_t)((rid >> 8) & 0xff);
    hdr[7] = (uint8_t)(rid & 0xff);
    hdr[8] = (uint8_t)((len >> 24) & 0xff);
    hdr[9] = (uint8_t)((len >> 16) & 0xff);
    hdr[10] = (uint8_t)((len >> 8) & 0xff);
    hdr[11] = (uint8_t)(len & 0xff);

    if (siddb_send_all(c->sock, hdr, 12) != 0) return -1;
    if (len > 0 && siddb_send_all(c->sock, json_body, len) != 0) return -1;

    uint8_t rhdr[12];
    if (siddb_recv_all(c->sock, rhdr, 12) != 0) return -1;
    if (rhdr[0] != 'S' || rhdr[1] != 'D' || rhdr[2] != 1) return -1;
    uint32_t rlen = ((uint32_t)rhdr[8] << 24) | ((uint32_t)rhdr[9] << 16) |
                    ((uint32_t)rhdr[10] << 8) | (uint32_t)rhdr[11];
    char *rbuf = (char *)malloc((size_t)rlen + 1);
    if (!rbuf) return -1;
    if (rlen > 0 && siddb_recv_all(c->sock, rbuf, rlen) != 0) {
        free(rbuf);
        return -1;
    }
    rbuf[rlen] = '\0';
    if (out_op) *out_op = rhdr[3];
    if (out_body) *out_body = rbuf;
    else free(rbuf);
    return 0;
}

SidDBClient *siddb_connect(const char *host, uint16_t port, const char *token, const char *ns) {
#ifdef _WIN32
    WSADATA wsa;
    WSAStartup(MAKEWORD(2, 2), &wsa);
#endif
    struct addrinfo hints, *res = NULL;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%u", (unsigned)(port ? port : 9090));
    if (getaddrinfo((host && host[0]) ? host : "127.0.0.1", port_str, &hints, &res) != 0) return NULL;

    siddb_sock_t s = SIDDB_INV_SOCK;
    for (struct addrinfo *p = res; p; p = p->ai_next) {
        s = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
        if (s == SIDDB_INV_SOCK) continue;
        if (connect(s, p->ai_addr, (int)p->ai_addrlen) == 0) break;
        siddb_sock_close(s);
        s = SIDDB_INV_SOCK;
    }
    freeaddrinfo(res);
    if (s == SIDDB_INV_SOCK) return NULL;

    int flag = 1;
    setsockopt(s, IPPROTO_TCP, TCP_NODELAY, (const char *)&flag, sizeof(flag));

    SidDBClient *c = (SidDBClient *)calloc(1, sizeof(SidDBClient));
    if (!c) {
        siddb_sock_close(s);
        return NULL;
    }
    c->sock = s;
    snprintf(c->ns, sizeof(c->ns), "%s", (ns && ns[0]) ? ns : "default");

    if (token && token[0]) {
        char esc_tok[512], body[600];
        siddb_json_escape(token, esc_tok, sizeof(esc_tok));
        snprintf(body, sizeof(body), "{\"token\":\"%s\"}", esc_tok);
        uint8_t rop = 0;
        char *rbody = NULL;
        int rc = siddb_rpc(c, 0x02, body, &rop, &rbody);
        int ok = (rc == 0 && rop != 0x7f && rbody && strstr(rbody, "\"ok\":true") != NULL);
        free(rbody);
        if (!ok) {
            siddb_close(c);
            return NULL;
        }
    }
    return c;
}

void siddb_close(SidDBClient *c) {
    if (!c) return;
    if (c->sock != SIDDB_INV_SOCK) siddb_sock_close(c->sock);
    free(c);
}

int siddb_ping(SidDBClient *c) {
    uint8_t rop = 0;
    char *rbody = NULL;
    if (siddb_rpc(c, 0x01, "{}", &rop, &rbody) != 0) return -1;
    int ok = (rop != 0x7f && rbody && strstr(rbody, "\"pong\":true") != NULL) ? 0 : -1;
    free(rbody);
    return ok;
}

int siddb_put(SidDBClient *c, const char *key, const char *value) {
    if (!c || !key) return -1;
    size_t klen = strlen(key), vlen = value ? strlen(value) : 0;
    size_t cap = klen * 2 + vlen * 2 + 256;
    char *ek = (char *)malloc(klen * 2 + 4);
    char *ev = (char *)malloc(vlen * 2 + 4);
    char *body = (char *)malloc(cap);
    if (!ek || !ev || !body) {
        free(ek); free(ev); free(body);
        return -1;
    }
    siddb_json_escape(key, ek, klen * 2 + 4);
    siddb_json_escape(value ? value : "", ev, vlen * 2 + 4);
    snprintf(body, cap, "{\"ns\":\"%s\",\"key\":\"%s\",\"value\":\"%s\"}", c->ns, ek, ev);
    uint8_t rop = 0;
    char *rbody = NULL;
    int rc = siddb_rpc(c, 0x03, body, &rop, &rbody);
    int ok = (rc == 0 && rop != 0x7f && rbody && strstr(rbody, "\"ok\":true") != NULL) ? 0 : -1;
    free(rbody);
    free(ek);
    free(ev);
    free(body);
    return ok;
}

int siddb_get(SidDBClient *c, const char *key, char **out_value, int *out_found) {
    if (!c || !key) return -1;
    if (out_value) *out_value = NULL;
    if (out_found) *out_found = 0;
    size_t klen = strlen(key);
    char *ek = (char *)malloc(klen * 2 + 4);
    char *body = (char *)malloc(klen * 2 + 256);
    if (!ek || !body) { free(ek); free(body); return -1; }
    siddb_json_escape(key, ek, klen * 2 + 4);
    snprintf(body, klen * 2 + 256, "{\"ns\":\"%s\",\"key\":\"%s\"}", c->ns, ek);
    uint8_t rop = 0;
    char *rbody = NULL;
    int rc = siddb_rpc(c, 0x04, body, &rop, &rbody);
    free(ek);
    free(body);
    if (rc != 0 || rop == 0x7f || !rbody) {
        free(rbody);
        return -1;
    }
    if (strstr(rbody, "\"found\":true") != NULL) {
        if (out_found) *out_found = 1;
        const char *vp = strstr(rbody, "\"value\":\"");
        if (vp && out_value) {
            vp += 9;
            size_t cap = strlen(vp) + 1;
            char *val = (char *)malloc(cap);
            if (val) {
                size_t j = 0;
                for (size_t i = 0; vp[i] && vp[i] != '"'; ++i) {
                    if (vp[i] == '\\' && vp[i + 1]) {
                        ++i;
                        if (vp[i] == 'n') val[j++] = '\n';
                        else if (vp[i] == 'r') val[j++] = '\r';
                        else if (vp[i] == 't') val[j++] = '\t';
                        else val[j++] = vp[i];
                    } else {
                        val[j++] = vp[i];
                    }
                }
                val[j] = '\0';
                *out_value = val;
            }
        }
    }
    free(rbody);
    return 0;
}

int siddb_del(SidDBClient *c, const char *key) {
    if (!c || !key) return -1;
    size_t klen = strlen(key);
    char *ek = (char *)malloc(klen * 2 + 4);
    char *body = (char *)malloc(klen * 2 + 256);
    if (!ek || !body) { free(ek); free(body); return -1; }
    siddb_json_escape(key, ek, klen * 2 + 4);
    snprintf(body, klen * 2 + 256, "{\"ns\":\"%s\",\"key\":\"%s\"}", c->ns, ek);
    uint8_t rop = 0;
    char *rbody = NULL;
    int rc = siddb_rpc(c, 0x05, body, &rop, &rbody);
    int ok = (rc == 0 && rop != 0x7f && rbody && strstr(rbody, "\"ok\":true") != NULL) ? 0 : -1;
    free(rbody);
    free(ek);
    free(body);
    return ok;
}

#endif /* SIDDB_IMPLEMENTATION */
#endif /* SIDDB_H */
