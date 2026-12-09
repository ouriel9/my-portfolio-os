/**
 * The mannequin's shader patch (MeshStandardMaterial + onBeforeCompile), for every mode.
 *
 * Clay (the v2 look, focus mode, the stills): the muscle highlight tint, the effort glow and the rim.
 * The per-muscle values now come from row 32 of the anatomy data texture instead of the old
 * `uPrim[22]` / `uSec[22]` uniform arrays (V3-SPEC §8.1, uniform limits).
 *
 * With `ANATOMY` defined (Muscles and Work map; one more program, compiled the first time a viewer
 * leaves clay):
 * - each vertex carries two muscles (`aAnatId`, `aAnatW`, `aAnatUV`); the fragment takes the slot with
 *   the larger interpolated weight, and draws the outline where the interpolated u or v crosses 0 or
 *   1, anti-aliased with `fwidth`;
 * - fibre lines are iso-lines of the architecture pattern (u; u + k·v; |u − c| + k·v; a triangle wave
 *   over the raphes + k·v), drawn at least one pixel wide with their intensity scaled down, and
 *   faded into the mean tone when they come closer than about 3 px (no shimmer);
 * - tendons are pale, borders get a groove;
 * - the work map reads R (level) with `texture()` at a tile coordinate clamped to texel centres, and
 *   G / B / A (evidence, stabiliser, deep) with `texelFetch`, which never filters;
 * - contested or limited evidence gets a screen-space diagonal hatch, distinct from the fibre lines;
 * - per-muscle L / L_rest and dL/dt arrive as packed vec4 uniforms: the optional belly bulge (vertex)
 *   and the glow timing (the glow shows while THAT muscle shortens under load).
 */
import { GROUP_ROW, PARAM_ROW, TEX_H, TEX_W, TILE_COLS, TILE_U, TILE_V } from './workTexture'

export const ANATOMY_DEBUG = { none: 0, uv: 1, regions: 2, fibre: 3, slots: 4 } as const
export type AnatomyDebug = keyof typeof ANATOMY_DEBUG

export const ANATOMY_MODE_CODE = { clay: 0, muscles: 1, work: 2 } as const

/** Shader-side constants (shared by both programs). */
function defines(nState: number): string {
  return `#define ANAT_TEX_W ${TEX_W}.0
#define ANAT_TEX_H ${TEX_H}.0
#define ANAT_GROUP_ROW ${GROUP_ROW}
#define ANAT_PARAM_ROW ${PARAM_ROW}
#define ANAT_TILE_COLS ${TILE_COLS}
#define ANAT_TILE_U ${TILE_U}
#define ANAT_TILE_V ${TILE_V}
#define ANAT_NSTATE ${nState}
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
attribute vec2 aAnatId;
attribute vec2 aAnatW;
attribute vec4 aAnatUV;
uniform vec4 uMuscleState[ANAT_NSTATE];
uniform float uAnatBulge;
flat varying vec2 vAnatId;
flat varying vec4 vAnatMech;
varying vec2 vAnatW;
varying vec4 vAnatUV;
vec2 anatState(int id) {
  vec4 s = uMuscleState[id / 2];
  return (id - (id / 2) * 2) == 0 ? s.xy : s.zw;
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
  float prof = pow(anatBump(uv.y, p0.b, 1.0 - p0.a, p2.b) * anatBump(uv.x, 0.0, 1.0, p2.a), 0.6);
  float ratio = max(anatState(id).x, 1e-3);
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
  vAnatUV = aAnatUV;
  vAnatMech = vec4(anatState(int(aAnatId.x + 0.5)), anatState(int(aAnatId.y + 0.5)));
#endif
`

const VERTEX_BULGE = `#include <begin_vertex>
#ifdef ANATOMY
  if (uAnatBulge > 0.5) {
    transformed += normal * (anatBulgeAt(int(aAnatId.x + 0.5), aAnatUV.xy, aAnatW.x) + anatBulgeAt(int(aAnatId.y + 0.5), aAnatUV.zw, aAnatW.y));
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
uniform float uHatchPx;
uniform vec3 uMuscleTone;
uniform vec3 uTendonTone;
uniform vec3 uWorkBase;
uniform vec3 uLevel1;
uniform vec3 uLevel2;
uniform vec3 uLevel3;
flat varying vec2 vAnatId;
flat varying vec4 vAnatMech;
varying vec2 vAnatW;
varying vec4 vAnatUV;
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
// lines come closer than ~3 px. lw = line width as a share of the spacing.
float anatLines(float x, float lw) {
  float fw = max(fwidth(x), 1e-5);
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
  if (uAnatMode == 2) {
    // group-level work map for muscles without a sheet: R = level / 3, G = present
    float lvl = se > 0.004 ? clamp(3.0 * pr / se, 0.0, 3.0) : 0.0;
    vec3 wc = anatRamp(lvl);
    if (vGrpHatch > 0.5) wc = mix(wc, mix(wc, uWorkBase, 0.55), anatHatch());
    col = mix(mix(col, uWorkBase, 0.6 * vMus), wc, clamp(se, 0.0, 1.0) * 0.92);
    glow = pr * (0.02 + 0.16 * uEffort);
  }
  int aSlot = vAnatW.y > vAnatW.x ? 1 : 0;
  float aW = max(vAnatW.x, vAnatW.y);
  vec2 auv = aSlot == 1 ? vAnatUV.zw : vAnatUV.xy;
  int aId = int((aSlot == 1 ? vAnatId.y : vAnatId.x) + 0.5);
  vec2 aMech = aSlot == 1 ? vAnatMech.zw : vAnatMech.xy;
  if (anatSkin && aW > 0.002) {
    vec2 fuv = max(fwidth(auv), vec2(1e-5));
    vec2 lo = smoothstep(-fuv * 0.75, fuv * 0.75, auv);
    vec2 hi = smoothstep(-fuv * 0.75, fuv * 0.75, 1.0 - auv);
    float cover = lo.x * lo.y * hi.x * hi.y * smoothstep(0.0, 0.45, aW);
    vec4 p0 = texelFetch(uAnatTex, ivec2(aId, ANAT_PARAM_ROW), 0);
    vec4 p1 = texelFetch(uAnatTex, ivec2(aId, ANAT_PARAM_ROW + 1), 0);
    int arch = int(p0.r * 255.0 + 0.5);
    float lines = max(p0.g * 255.0, 1.0);
    float u = clamp(auv.x, 0.0, 1.0);
    float v = clamp(auv.y, 0.0, 1.0);
    float k = p1.r * 255.0 / 32.0;
    float s = u;
    if (arch == 1) s = u + k * v;
    else if (arch == 2) s = abs(u - p1.g) + k * v;
    else if (arch == 3) { float n = max(p1.g * 255.0, 1.0); s = abs(fract(u * n) - 0.5) / n + k * v; }
    float fv = fwidth(v);
    // the tendon edge blends over ~a third of the tendon's own length (a short origin stays short)
    float twp = max(0.006, 0.35 * p0.b) + fv;
    float twd = max(0.006, 0.35 * p0.a) + fv;
    float tendon = max(1.0 - smoothstep(p0.b - twp, p0.b + twp, v), smoothstep(1.0 - p0.a - twd, 1.0 - p0.a + twd, v));
    float fib = anatLines(s * lines * mix(1.0, 2.0, tendon), mix(0.2, 0.12, tendon));
    float gw = max(p1.b, 0.004);
    float edge = min(min(auv.x, 1.0 - auv.x) / gw, min(auv.y, 1.0 - auv.y) / (gw * 0.6));
    float groove = 1.0 - smoothstep(0.0, 1.0, edge);
    bool deep = p1.a > 0.5;
    vec3 mcol = mix(uMuscleTone, uTendonTone, tendon);
    mcol = mix(mcol, mcol * 0.62, fib * mix(0.7, 0.35, tendon));
    mcol *= 1.0 - 0.32 * groove;
    if (uAnatMode == 2) {
      // the anatomy desaturated under a single-hue heat ramp
      ivec2 tile = ivec2((aId - (aId / ANAT_TILE_COLS) * ANAT_TILE_COLS) * ANAT_TILE_U, (aId / ANAT_TILE_COLS) * ANAT_TILE_V);
      vec2 tc = clamp(vec2(u * float(ANAT_TILE_U), v * float(ANAT_TILE_V)), vec2(0.5), vec2(float(ANAT_TILE_U) - 0.5, float(ANAT_TILE_V) - 0.5));
      float level = texture(uAnatTex, (vec2(tile) + tc) / vec2(ANAT_TEX_W, ANAT_TEX_H)).r * 3.0;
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
      float timing = aMech.y < -0.02 ? 1.0 : (aMech.y > 0.02 ? 0.35 : 0.2);
      glow = mix(glow, (stab ? 0.0 : level / 3.0) * (0.02 + 0.18 * uEffort * timing), cover);
    }
    if (deep) {
      // deep muscle: a dashed outline with a faint fill, never drawn as if on the surface
      float dash = step(0.5, fract((auv.x + auv.y) * 18.0));
      float ring = 1.0 - smoothstep(1.0, 2.2, edge);
      mcol = mix(mix(col, mcol, 0.35), mcol * 0.8, ring * dash);
    }
    if (uAnatDebug == 1) {
      mcol = vec3(u, v, 0.15) * (1.0 - 0.6 * anatLines(u * 10.0, 0.08)) * (1.0 - 0.6 * anatLines(v * 10.0, 0.08));
    } else if (uAnatDebug == 2) {
      ivec2 tile = ivec2((aId - (aId / ANAT_TILE_COLS) * ANAT_TILE_COLS) * ANAT_TILE_U, (aId / ANAT_TILE_COLS) * ANAT_TILE_V);
      ivec2 cell = tile + ivec2(clamp(int(u * float(ANAT_TILE_U)), 0, ANAT_TILE_U - 1), clamp(int(v * float(ANAT_TILE_V)), 0, ANAT_TILE_V - 1));
      int r = int(texelFetch(uAnatTex, cell, 0).r * 3.0 + 0.5);
      mcol = r == 1 ? vec3(0.85, 0.3, 0.25) : r == 2 ? vec3(0.25, 0.6, 0.85) : r == 3 ? vec3(0.95, 0.8, 0.2) : vec3(0.6);
      mcol = mix(mcol, vec3(0.1), groove);
    } else if (uAnatDebug == 3) {
      mcol = mix(vec3(0.97), vec3(0.08), anatLines(s * lines, 0.18));
    } else if (uAnatDebug == 4) {
      mcol = mix(vec3(0.9), aSlot == 0 ? vec3(0.9, 0.15, 0.1) : vec3(0.1, 0.3, 0.95), aW);
    }
    col = mix(col, mcol, cover);
  }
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
