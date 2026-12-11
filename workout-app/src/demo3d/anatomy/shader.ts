/**
 * The mannequin's shader patch (MeshStandardMaterial + onBeforeCompile), for every mode.
 *
 * Clay (the v2 look, focus mode, the stills): the muscle highlight tint, the effort glow and the rim.
 * The per-muscle values now come from row 32 of the anatomy data texture instead of the old
 * `uPrim[22]` / `uSec[22]` uniform arrays (V3-SPEC §8.1, uniform limits).
 *
 * With `ANATOMY` defined (Muscles and Work map; one more program, compiled the first time a viewer
 * leaves clay):
 * - each vertex carries four muscles (`aAnatId`, `aAnatW`, `aAnatUV0`, `aAnatUV1`: packed bytes and
 *   16-bit (u, v), `bake.ts`); the fragment takes the slot with the largest interpolated weight inside
 *   its own outline, and draws the outline where the interpolated u or v crosses 0 or 1, anti-aliased
 *   with `fwidth`;
 * - fibre lines are iso-lines of the architecture pattern (u; u + k·v; |u − c| + k·v; a triangle wave
 *   over the raphes + k·v), per band of the sheet (`pattern.ts`, the CPU mirror), drawn at least one
 *   pixel wide with their intensity scaled down, and faded into the mean tone when they come closer
 *   than about 3 px (no shimmer);
 * - tendons are pale, borders get a groove, and so does the start of a band with its own pattern;
 * - a deep muscle is never drawn as the surface: where it lies under a superficial one (the vastus
 *   intermedius under the rectus femoris) it shows as a dashed outline, with a faint fill of its level
 *   in the work map;
 * - the work map reads R (level) with `textureLod()` at a tile coordinate clamped to texel centres, and
 *   G / B / A (evidence, stabiliser, deep) with `texelFetch`, which never filters;
 * - contested or limited evidence gets a screen-space diagonal hatch, distinct from the fibre lines;
 * - per-band L / L_rest and dL/dt arrive as packed vec4 uniforms (two per muscle id): the optional
 *   belly bulge (vertex) and the glow timing (the glow shows while THAT part shortens under load).
 */
import { UV_MAX, UV_MIN } from './bake'
import { BAND_ROW, GROUP_ROW, INSET_ROW, PARAM_ROW, TEX_H, TEX_W, TILE_COLS, TILE_U, TILE_V } from './workTexture'

export const ANATOMY_DEBUG = { none: 0, uv: 1, regions: 2, fibre: 3, slots: 4 } as const
export type AnatomyDebug = keyof typeof ANATOMY_DEBUG

export const ANATOMY_MODE_CODE = { clay: 0, muscles: 1, work: 2 } as const

/** Shader-side constants (shared by both programs). */
function defines(nState: number): string {
  return `#define ANAT_TEX_W ${TEX_W}.0
#define ANAT_TEX_H ${TEX_H}.0
#define ANAT_GROUP_ROW ${GROUP_ROW}
#define ANAT_PARAM_ROW ${PARAM_ROW}
#define ANAT_BAND_ROW ${BAND_ROW}
#define ANAT_INSET_ROW ${INSET_ROW}
#define ANAT_TILE_COLS ${TILE_COLS}
#define ANAT_TILE_U ${TILE_U}
#define ANAT_TILE_V ${TILE_V}
#define ANAT_NSTATE ${nState}
#define ANAT_UV_MIN ${UV_MIN.toFixed(1)}
#define ANAT_UV_SPAN ${(UV_MAX - UV_MIN).toFixed(1)}
`
}

const VERTEX_HEAD = `attribute vec4 aMusIdx;
attribute vec4 aMusW;
uniform highp sampler2D uAnatTex;
varying float vPrim;
varying float vSec;
varying float vMus;
varying float vGrpHatch;
#ifdef ANATOMY
attribute vec4 aAnatId;
attribute vec4 aAnatW;
attribute vec4 aAnatUV0;
attribute vec4 aAnatUV1;
uniform vec4 uMuscleState[ANAT_NSTATE];
uniform float uAnatBulge;
flat varying vec4 vAnatId;
varying vec4 vAnatRate;
varying vec4 vAnatW;
varying vec4 vAnatUV0;
varying vec4 vAnatUV1;
// The band of the sheet at u (row 34: band count, the u where bands 0 and 1 end).
int anatBand(int id, float u) {
  vec4 p1 = texelFetch(uAnatTex, ivec2(id, ANAT_PARAM_ROW + 1), 0);
  int nb = int(p1.r * 255.0 + 0.5);
  if (nb > 1 && u > p1.g) return (nb > 2 && u > p1.b) ? 2 : 1;
  return 0;
}
// (L / L_rest, dL/dt) of muscle id at (u, v): two vec4 per id, one component per band and the 4th for
// the inset region (row 39: its box; the medial head of the triceps has its own line).
vec2 anatState(int id, vec2 uv) {
  vec4 r = uMuscleState[id * 2];
  vec4 d = uMuscleState[id * 2 + 1];
  vec4 ib = texelFetch(uAnatTex, ivec2(id, ANAT_INSET_ROW), 0);
  if (ib.y > ib.x && uv.x >= ib.x && uv.x <= ib.y && uv.y >= ib.z && uv.y <= ib.w) return vec2(r.w, d.w);
  int b = anatBand(id, uv.x);
  return b == 0 ? vec2(r.x, d.x) : (b == 1 ? vec2(r.y, d.y) : vec2(r.z, d.z));
}
float anatBump(float x, float a, float b, float p) {
  if (x <= a || x >= b) return 0.0;
  p = clamp(p, a + 1e-4, b - 1e-4);
  float t = x < p ? (x - a) / (p - a) : (b - x) / (b - p);
  return sin(1.5707963 * t);
}
// Length-driven belly bulge (bind space, along the normal, before skinning); see mechanics.ts.
float anatBulgeAt(int id, vec2 uv, float w) {
  vec4 p0 = texelFetch(uAnatTex, ivec2(id, ANAT_PARAM_ROW), 0);
  vec4 p2 = texelFetch(uAnatTex, ivec2(id, ANAT_PARAM_ROW + 2), 0);
  float bulge = p2.r * 4.0;
  if (bulge <= 0.0 || w <= 0.0) return 0.0;
  float thick = p2.g * 255.0 * 0.0001;
  float prof = pow(anatBump(uv.y, p0.g, 1.0 - p0.b, p2.b) * anatBump(uv.x, 0.0, 1.0, p2.a), 0.6);
  float ratio = max(anatState(id, uv).x, 1e-3);
  float k = clamp(sqrt(1.0 / ratio) - 1.0, -0.1, 0.25);
  return clamp(thick * prof * bulge * k * w, -0.006, 0.006);
}
#endif
void main() {
  {
    ivec4 mi = ivec4(aMusIdx + 0.5);
    vec4 g0 = texelFetch(uAnatTex, ivec2(mi.x, ANAT_GROUP_ROW), 0);
    vec4 g1 = texelFetch(uAnatTex, ivec2(mi.y, ANAT_GROUP_ROW), 0);
    vec4 g2 = texelFetch(uAnatTex, ivec2(mi.z, ANAT_GROUP_ROW), 0);
    vec4 g3 = texelFetch(uAnatTex, ivec2(mi.w, ANAT_GROUP_ROW), 0);
    vPrim = aMusW.x * g0.r + aMusW.y * g1.r + aMusW.z * g2.r + aMusW.w * g3.r;
    vSec = aMusW.x * g0.g + aMusW.y * g1.g + aMusW.z * g2.g + aMusW.w * g3.g;
    vGrpHatch = aMusW.x * g0.b + aMusW.y * g1.b + aMusW.z * g2.b + aMusW.w * g3.b;
    vMus = clamp(aMusW.x + aMusW.y + aMusW.z + aMusW.w, 0.0, 1.0);
  }
#ifdef ANATOMY
  vAnatId = aAnatId;
  vAnatW = aAnatW;
  // (u, v) are stored as 16-bit fractions of [ANAT_UV_MIN, ANAT_UV_MIN + ANAT_UV_SPAN]
  vAnatUV0 = aAnatUV0 * ANAT_UV_SPAN + ANAT_UV_MIN;
  vAnatUV1 = aAnatUV1 * ANAT_UV_SPAN + ANAT_UV_MIN;
  // dL/dt per slot (the fragment's glow timing; L / L_rest only drives the bulge, here in the vertex)
  vAnatRate = vec4(
    anatState(int(aAnatId.x + 0.5), vAnatUV0.xy).y, anatState(int(aAnatId.y + 0.5), vAnatUV0.zw).y,
    anatState(int(aAnatId.z + 0.5), vAnatUV1.xy).y, anatState(int(aAnatId.w + 0.5), vAnatUV1.zw).y);
#endif
`

const VERTEX_BULGE = `#include <begin_vertex>
#ifdef ANATOMY
  if (uAnatBulge > 0.5) {
    transformed += normal * (
      anatBulgeAt(int(aAnatId.x + 0.5), vAnatUV0.xy, aAnatW.x) + anatBulgeAt(int(aAnatId.y + 0.5), vAnatUV0.zw, aAnatW.y) +
      anatBulgeAt(int(aAnatId.z + 0.5), vAnatUV1.xy, aAnatW.z) + anatBulgeAt(int(aAnatId.w + 0.5), vAnatUV1.zw, aAnatW.w));
  }
#endif`

const FRAGMENT_HEAD = `uniform vec3 uAccent;
uniform vec3 uSecondary;
uniform vec3 uBody;
uniform vec3 uRestShade;
uniform float uEffort;
uniform vec3 uRimColor;
uniform float uRim;
varying float vPrim;
varying float vSec;
varying float vMus;
varying float vGrpHatch;
#ifdef ANATOMY
uniform highp sampler2D uAnatTex;
uniform int uAnatMode;
uniform int uAnatDebug;
uniform float uAnatFade;
uniform float uHatchPx;
uniform vec3 uMuscleTone;
uniform vec3 uTendonTone;
uniform vec3 uWorkBase;
uniform vec3 uLevel1;
uniform vec3 uLevel2;
uniform vec3 uLevel3;
flat varying vec4 vAnatId;
varying vec4 vAnatRate;
varying vec4 vAnatW;
varying vec4 vAnatUV0;
varying vec4 vAnatUV1;
vec3 anatRamp(float level) {
  vec3 c = mix(uWorkBase, uLevel1, clamp(level, 0.0, 1.0));
  c = mix(c, uLevel2, clamp(level - 1.0, 0.0, 1.0));
  return mix(c, uLevel3, clamp(level - 2.0, 0.0, 1.0));
}
// Screen-space diagonal hatch (1 = stripe), anti-aliased; never aligned with the fibres.
float anatHatch() {
  float x = (gl_FragCoord.x + gl_FragCoord.y) / uHatchPx;
  float d = abs(fract(x) - 0.5);
  float aa = 1.0 / uHatchPx;
  return 1.0 - smoothstep(0.25 - aa, 0.25 + aa, d);
}
// Anti-aliased iso-lines of x (1 on a line), at least one pixel wide; fade to the mean when the
// lines come closer than ~3 px. lw = line width as a share of the spacing; fwx = fwidth(x), taken by
// the caller in uniform control flow.
float anatLines(float x, float fwx, float lw) {
  float fw = max(fwx, 1e-5);
  float drawn = max(lw, fw);
  float d = abs(fract(x - 0.5) - 0.5);
  float l = (1.0 - smoothstep(drawn * 0.5 - fw * 0.5, drawn * 0.5 + fw * 0.5, d)) * (lw / drawn);
  return mix(l, lw, smoothstep(0.22, 0.45, fw));
}
#endif
void main() {`

const FRAGMENT_COLOR = `#include <color_fragment>
  float pr = clamp(vPrim, 0.0, 1.0);
  float se = clamp(vSec, 0.0, 1.0);
  bool anatSkin = diffuseColor.r > 0.99;
  // white vertex colour = skin (takes the body colour); anything else is an absolute colour (shoes)
  vec3 base = anatSkin ? uBody : diffuseColor.rgb;
  vec3 col = mix(base, base * uRestShade, vMus);
  float glow = 0.0;
#ifdef ANATOMY
  // until the bake lands (a worker, V3-SPEC §8.6) the figure is plain clay; the anatomy fades in
  vec3 anatClay = col;
  if (uAnatMode == 2) {
    // group-level work map for muscles without a sheet: R = level / 3, G = present
    float lvl = se > 0.004 ? clamp(3.0 * pr / se, 0.0, 3.0) : 0.0;
    vec3 wc = anatRamp(lvl);
    if (vGrpHatch > 0.5) wc = mix(wc, mix(wc, uWorkBase, 0.55), anatHatch());
    col = mix(mix(col, uWorkBase, 0.6 * vMus), wc, clamp(se, 0.0, 1.0) * 0.92);
    glow = pr * (0.02 + 0.16 * uEffort);
  }
  {
  // The base slot: the largest weight inside its own outline (a halo never hides the muscle next to
  // it). A muscle that covers another (row 33 A = 128: the deltoid over the triceps' origin, the
  // trapezius over the rhomboids) wins inside its own outline, decided per pixel, so the border between
  // them is the cover's own anti-aliased outline; a deep muscle (A = 255) shows only where no
  // superficial one is drawn.
  // The only derivatives are the fwidth(vAnatUV0 / 1) here, in uniform control flow: inside a branch
  // that some pixels of a 2 × 2 quad skip, derivatives are undefined (GLSL ES 3.00 §8.9), and some
  // mobile GPUs then return garbage along the muscle's edge. Every other screen-space width is one of
  // these, taken per slot and chained by hand: the fwidth of a value picked per pixel (auv, s) would
  // jump wherever the pixels of a quad pick different slots, and blur the outline and fibres there into
  // a pale seam.
  vec4 fwA = max(fwidth(vAnatUV0), vec4(1e-5));
  vec4 fwB = max(fwidth(vAnatUV1), vec4(1e-5));
  vec2 sUV[4];
  vec2 slotFw[4];
  sUV[0] = vAnatUV0.xy; sUV[1] = vAnatUV0.zw; sUV[2] = vAnatUV1.xy; sUV[3] = vAnatUV1.zw;
  slotFw[0] = fwA.xy; slotFw[1] = fwA.zw; slotFw[2] = fwB.xy; slotFw[3] = fwB.zw;
  vec4 sQ[4];
  int sId[4];
  float sIn[4];
  float sDeep[4];
  int aSlot = 0;
  float best = -1e9;
  for (int k = 0; k < 4; k++) {
    sId[k] = int(vAnatId[k] + 0.5);
    sQ[k] = texelFetch(uAnatTex, ivec2(sId[k], ANAT_PARAM_ROW), 0);
    vec2 lo = smoothstep(-slotFw[k] * 0.75, slotFw[k] * 0.75, sUV[k]);
    vec2 hi = smoothstep(-slotFw[k] * 0.75, slotFw[k] * 0.75, 1.0 - sUV[k]);
    sDeep[k] = step(0.75, sQ[k].a);
    sIn[k] = vAnatW[k] * lo.x * lo.y * hi.x * hi.y;
    float score = sIn[k] * (1.0 + step(0.25, sQ[k].a) * (1.0 - sDeep[k])) - 0.5 * sDeep[k];
    if (score > best) { best = score; aSlot = k; }
  }
  float aW = vAnatW[aSlot];
  // a superficial muscle in another slot, right here (the covered one along a cover's border)
  float oIn = 0.0;
  for (int k = 0; k < 4; k++) if (k != aSlot) oIn = max(oIn, sIn[k] * (1.0 - sDeep[k]));
  vec2 auv = sUV[aSlot];
  int aId = sId[aSlot];
  float aRate = vAnatRate[aSlot];
  vec4 p0 = sQ[aSlot];
  vec4 p1 = texelFetch(uAnatTex, ivec2(aId, ANAT_PARAM_ROW + 1), 0);
  vec2 fuv = slotFw[aSlot];
  float lines = max(p0.r * 255.0, 1.0);
  float u = clamp(auv.x, 0.0, 1.0);
  float v = clamp(auv.y, 0.0, 1.0);
  // the band at u and its pattern (pattern.ts)
  int nb = int(p1.r * 255.0 + 0.5);
  int band = (nb > 1 && u > p1.g) ? ((nb > 2 && u > p1.b) ? 2 : 1) : 0;
  float b0 = band == 0 ? 0.0 : (band == 1 ? p1.g : p1.b);
  float b1 = band == nb - 1 ? 1.0 : (band == 0 ? p1.g : p1.b);
  vec4 pb = texelFetch(uAnatTex, ivec2(aId, ANAT_BAND_ROW + band), 0);
  int arch = int(pb.r * 255.0 + 0.5);
  float k = (pb.g * 255.0 - 128.0) / 16.0;
  bool glob = pb.a > 0.5;
  float bw = glob ? 1.0 : max(b1 - b0, 1e-3);
  float ul = glob ? u : (u - b0) / bw;
  float f = ul;
  if (arch == 2) f = abs(ul - pb.b);
  else if (arch == 3) { float n = max(pb.b * 255.0, 1.0); f = abs(fract(ul * n) - 0.5) / n; }
  float kv = arch == 0 ? 0.0 : k;
  float s = bw * (f + kv * v);
  // |ds/du| = 1 for every pattern (f moves at 1 / bw along u), |ds/dv| = bw · |k|
  float sFw1 = fuv.x + bw * abs(kv) * fuv.y;
  float fv = fuv.y;
  // the tendon edge blends over ~a third of the tendon's own length (a short origin stays short)
  float twp = max(0.006, 0.35 * p0.g) + fv;
  float twd = max(0.006, 0.35 * p0.b) + fv;
  float tendon = max(1.0 - smoothstep(p0.g - twp, p0.g + twp, v), smoothstep(1.0 - p0.b - twd, 1.0 - p0.b + twd, v));
  float fibX = s * lines * mix(1.0, 2.0, tendon);
  float fibFw = sFw1 * lines * mix(1.0, 2.0, tendon);
  float sFw = sFw1 * lines;
  float uFw = 10.0 * fuv.x;
  float vFw = 10.0 * fuv.y;
  if (anatSkin && aW > 0.002) {
    vec2 lo = smoothstep(-fuv * 0.75, fuv * 0.75, auv);
    vec2 hi = smoothstep(-fuv * 0.75, fuv * 0.75, 1.0 - auv);
    // along a cover's border the covered muscle continues right under it: no pale gap between the two
    float cover = max(lo.x * lo.y * hi.x * hi.y * smoothstep(0.0, 0.45, aW), smoothstep(0.0, 0.45, oIn));
    float fib = anatLines(fibX, fibFw, mix(0.2, 0.12, tendon));
    float gw = max(p1.a, 0.004);
    float edge = min(min(auv.x, 1.0 - auv.x) / gw, min(auv.y, 1.0 - auv.y) / (gw * 0.6));
    float groove = 1.0 - smoothstep(0.0, 1.0, edge);
    if (!glob) {
      // the groove between two heads (a band with its own pattern), fading out over the tendon
      float be = min(band > 0 ? u - b0 : 1.0, band < nb - 1 ? b1 - u : 1.0) / (gw * 0.8);
      groove = max(groove, 0.7 * (1.0 - smoothstep(0.0, 1.0, be)) * (1.0 - tendon));
    }
    bool deep = p0.a > 0.75;
    vec3 mcol = mix(uMuscleTone, uTendonTone, tendon);
    mcol = mix(mcol, mcol * 0.62, fib * mix(0.7, 0.35, tendon));
    mcol *= 1.0 - 0.32 * groove;
    if (uAnatMode == 2) {
      // the anatomy desaturated under a single-hue heat ramp
      ivec2 tile = ivec2((aId - (aId / ANAT_TILE_COLS) * ANAT_TILE_COLS) * ANAT_TILE_U, (aId / ANAT_TILE_COLS) * ANAT_TILE_V);
      vec2 tc = clamp(vec2(u * float(ANAT_TILE_U), v * float(ANAT_TILE_V)), vec2(0.5), vec2(float(ANAT_TILE_U) - 0.5, float(ANAT_TILE_V) - 0.5));
      // explicit LOD 0: an implicit-LOD read takes derivatives, and this runs inside a branch
      float level = textureLod(uAnatTex, (vec2(tile) + tc) / vec2(ANAT_TEX_W, ANAT_TEX_H), 0.0).r * 3.0;
      ivec2 cell = tile + ivec2(clamp(int(u * float(ANAT_TILE_U)), 0, ANAT_TILE_U - 1), clamp(int(v * float(ANAT_TILE_V)), 0, ANAT_TILE_V - 1));
      vec4 cat = texelFetch(uAnatTex, cell, 0);
      int g = int(cat.g * 255.0 + 0.5);
      int b = int(cat.b * 255.0 + 0.5);
      bool stab = (b - (b / 2) * 2) == 1;
      bool hatched = g >= 16;
      vec3 wc = anatRamp(stab ? 0.0 : level);
      // fibre lines and tendons stay visible, quietly
      wc = mix(wc, mix(wc, uTendonTone, 0.55), tendon * 0.6);
      wc = mix(wc, wc * 0.8, fib * 0.55);
      wc *= 1.0 - 0.25 * groove;
      if (stab) {
        // a stabiliser is drawn as an outline only
        float ring = 1.0 - smoothstep(1.2, 2.6, edge);
        wc = mix(wc, uLevel1 * 0.92, ring);
      }
      if (hatched) wc = mix(wc, mix(wc, uWorkBase, 0.6), anatHatch());
      mcol = wc;
      // computed timing (V3-SPEC §8.5): glow while this muscle shortens under load
      float timing = aRate < -0.02 ? 1.0 : (aRate > 0.02 ? 0.35 : 0.2);
      glow = mix(glow, (stab ? 0.0 : level / 3.0) * (0.02 + 0.18 * uEffort * timing), cover);
    }
    if (deep) {
      // deep muscle: a dashed outline with a faint fill, never drawn as if on the surface
      float dash = step(0.5, fract((auv.x + auv.y) * 18.0));
      float ring = 1.0 - smoothstep(1.0, 2.2, edge);
      mcol = mix(mix(col, mcol, 0.35), mcol * 0.8, ring * dash);
    } else {
      // a deep muscle in another slot, under this one: its dashed outline (and in the work map a faint
      // fill of its level)
      for (int k = 0; k < 4; k++) {
        if (k == aSlot || sDeep[k] < 0.5 || vAnatW[k] <= 0.02) continue;
        int oId = sId[k];
        vec2 ouv = sUV[k];
        vec2 inPx = min(ouv, 1.0 - ouv) / slotFw[k];
        float px = min(inPx.x, inPx.y);
        float inside = smoothstep(-0.5, 0.5, px) * smoothstep(0.0, 0.45, vAnatW[k]);
        float oring = inside * (1.0 - smoothstep(1.4, 2.4, px));
        float odash = step(0.45, fract((ouv.x * 3.0 + ouv.y) * 9.0));
        if (uAnatMode == 2) {
          ivec2 otile = ivec2((oId - (oId / ANAT_TILE_COLS) * ANAT_TILE_COLS) * ANAT_TILE_U, (oId / ANAT_TILE_COLS) * ANAT_TILE_V);
          vec2 otc = clamp(vec2(clamp(ouv.x, 0.0, 1.0) * float(ANAT_TILE_U), clamp(ouv.y, 0.0, 1.0) * float(ANAT_TILE_V)), vec2(0.5), vec2(float(ANAT_TILE_U) - 0.5, float(ANAT_TILE_V) - 0.5));
          float olevel = textureLod(uAnatTex, (vec2(otile) + otc) / vec2(ANAT_TEX_W, ANAT_TEX_H), 0.0).r * 3.0;
          mcol = mix(mcol, anatRamp(olevel), 0.22 * inside * step(0.5, olevel));
          // the outline takes the deep muscle's own level; unworked, it stays a neutral ink
          vec3 oink = olevel < 0.5 ? mcol * 0.55 : anatRamp(olevel) * 0.55;
          mcol = mix(mcol, oink, oring * odash);
        } else {
          mcol = mix(mcol, mcol * 0.5, oring * odash);
        }
      }
    }
    if (uAnatDebug == 1) {
      mcol = vec3(u, v, 0.15) * (1.0 - 0.6 * anatLines(u * 10.0, uFw, 0.08)) * (1.0 - 0.6 * anatLines(v * 10.0, vFw, 0.08));
    } else if (uAnatDebug == 2) {
      ivec2 tile = ivec2((aId - (aId / ANAT_TILE_COLS) * ANAT_TILE_COLS) * ANAT_TILE_U, (aId / ANAT_TILE_COLS) * ANAT_TILE_V);
      ivec2 cell = tile + ivec2(clamp(int(u * float(ANAT_TILE_U)), 0, ANAT_TILE_U - 1), clamp(int(v * float(ANAT_TILE_V)), 0, ANAT_TILE_V - 1));
      int r = int(texelFetch(uAnatTex, cell, 0).r * 3.0 + 0.5);
      mcol = r == 1 ? vec3(0.85, 0.3, 0.25) : r == 2 ? vec3(0.25, 0.6, 0.85) : r == 3 ? vec3(0.95, 0.8, 0.2) : vec3(0.6);
      mcol = mix(mcol, vec3(0.1), groove);
    } else if (uAnatDebug == 3) {
      mcol = mix(vec3(0.97), vec3(0.08), anatLines(s * lines, sFw, 0.18));
    } else if (uAnatDebug == 4) {
      vec3 sc = aSlot == 0 ? vec3(0.9, 0.15, 0.1) : (aSlot == 1 ? vec3(0.1, 0.3, 0.95) : (aSlot == 2 ? vec3(0.1, 0.7, 0.25) : vec3(0.95, 0.75, 0.1)));
      mcol = mix(vec3(0.9), sc, aW);
    }
    col = mix(col, mcol, cover);
  }
  }
  col = mix(anatClay, col, uAnatFade);
  glow *= uAnatFade;
#else
  col = mix(col, uSecondary, se * 0.9);
  col = mix(col, uAccent, pr * 0.92);
  glow = pr * (0.03 + 0.2 * uEffort) + se * (0.006 + 0.04 * uEffort);
#endif
  diffuseColor.rgb = col;`

const FRAGMENT_EMISSIVE = `#include <emissivemap_fragment>
  {
    float ndv = clamp(dot(normalize(normal), normalize(vViewPosition)), 0.0, 1.0);
    totalEmissiveRadiance += uRimColor * pow(1.0 - ndv, 3.0) * uRim;
    totalEmissiveRadiance += uAccent * glow;
  }`

export interface ShaderLike {
  vertexShader: string
  fragmentShader: string
}

/** Patch three's standard shader for the mannequin (all modes). */
export function patchMannequinShader(shader: ShaderLike, nState: number): void {
  const d = defines(nState)
  shader.vertexShader = d + shader.vertexShader.replace('void main() {', VERTEX_HEAD).replace('#include <begin_vertex>', VERTEX_BULGE)
  shader.fragmentShader =
    d +
    shader.fragmentShader
      .replace('void main() {', FRAGMENT_HEAD)
      .replace('#include <color_fragment>', FRAGMENT_COLOR)
      .replace('#include <emissivemap_fragment>', FRAGMENT_EMISSIVE)
}

/** The GLSL the patch adds (tests: texelFetch for categories, the uniform budget). */
export const ANATOMY_GLSL = { vertex: VERTEX_HEAD + VERTEX_BULGE, fragment: FRAGMENT_HEAD + FRAGMENT_COLOR + FRAGMENT_EMISSIVE }
