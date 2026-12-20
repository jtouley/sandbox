/* The C ABI of hdr-ffi: JSON text in, JSON text out. Every returned string is freed with hdr_free. */
#ifndef HDR_H
#define HDR_H

#ifdef __cplusplus
extern "C" {
#endif

typedef struct HdrEngine HdrEngine;

/* Load the registry at config.root and open the lake at config.lake, read-only:
 * config is {"root": "<catalog, contracts and semantic folder>", "lake": "<lake folder>"}.
 * Returns NULL on failure and sets *error to a JSON {"refusal": {"code", "message"}} (free it with hdr_free). */
HdrEngine *hdr_open(const char *config, char **error);

/* Run one tool: request is {"tool": "<name>", "args": {...}}. Returns {"ok": ...} or {"refusal": {...}}.
 * Safe to call from several threads at once on one engine. Never NULL. */
char *hdr_call(const HdrEngine *engine, const char *request);

/* The tool names this engine answers, as a JSON array. */
char *hdr_tools(void);

void hdr_free(char *text);
void hdr_close(HdrEngine *engine);

#ifdef __cplusplus
}
#endif

#endif
