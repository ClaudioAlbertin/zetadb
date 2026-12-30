/* Draws a cluster as a diagram in three dimensions, with WebGL 2 and no library: flat boxes with outlines, lines with
   arrowheads, and text that lies on the plates. What it shows comes from cluster-stories.js, or in the view "Live" from
   the simulation in cluster-sim.js. What each part is, for those who point at it, is in cluster-parts.js. The page calls ZetaView(element). */
(function (root) {
'use strict';

const { STORIES, NAMES, PEOPLE, world, where, key, tree } = root.ZetaStories, { about, records, index } = root.ZetaParts;
const hex = h => [h >> 16 & 255, h >> 8 & 255, h & 255].map(v => v / 255);
const mix = (a, b, t) => [a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t, a[2] + (b[2] - a[2]) * t];
const clamp = (x, a, b) => Math.max(a === undefined ? 0 : a, Math.min(b === undefined ? 1 : b, x));
const ease = x => { x = clamp(x); return x * x * (3 - 2 * x); };
const BG = hex(0x0D0F14), PLATE = hex(0x161A23), LINE = hex(0x343B4C), PAPER = hex(0xF3F1EC), MUTE = hex(0x9AA0AE), DIM = hex(0x4A5163);
const ACC = hex(0x4C6FFF), OK = hex(0x6FD3A0), VOTE = hex(0xF2E27A), BAD = hex(0xFF7A7A), FILTER = hex(0xB79CF0);
const COLOR = [hex(0xE0A060), hex(0x6A87FF), hex(0x63CFA6)], SITE = 'ABC';

// ---- where things are ---------------------------------------------------------------------------------------------
const WIDTH = 8.2, GAP = 13, APP = { y: 13.4, z: -3.7 }, BESIDE = 2.8;
const LAYERS = [
  { k: 'net', y: 10, z: -4.1, d: 1.5, name: 'NETWORK', where: 'CONNECTIONS', tip: ['Network', 'Each client has one connection to a site, which carries many requests at once. One more leads to every other site.'] },
  { k: 'cpu', y: 8.3, z: -2.3, d: 2.9, name: 'THREADS', where: 'CPU CORES', tip: ['Threads', 'Each group of data belongs to one thread, which takes its writes from a queue, one after the other. One more thread writes the log, and three write and merge files in the background.'] },
  { k: 'mem', y: 6.5, z: -.4, d: 2.5, name: 'MEMTABLE', where: 'IN MEMORY', tip: ['Memtable', 'The newest records, in key order. Each group has four sorted trees of its own, so that several cores can write at once. The log has the same changes, but on disk, and in order of arrival. A full memtable is written to a file in level 0, and its large values to a blob file.'] },
  { k: 'log', y: 6.5, z: -1.15, d: 4.8, x: -5.65, w: 2.7, name: 'RAFT LOG', where: 'ON DISK', tip: ['Raft log', 'Every write goes here first, in order of arrival, and is then in the memtable as well. The log is for safety: reads never look into it. A single log serves replication and recovery, for all groups of the site, so many writes share a disk sync. White entries are not on disk yet.'] },
  { k: 'l0', y: 4.6, z: .85, d: 2.2, name: 'LEVEL 0', where: 'ON DISK', tip: ['Level 0', 'Files as they came from the memtable, in key order. Each spans all keys, so a read may have to ask every one. Once there are enough, they are merged into level 1.'] },
  { k: 'l1', y: 3, z: 2, d: 1.75, name: 'LEVEL 1', where: 'ON DISK', tip: ['Level 1', 'Files that do not overlap, in the order of their keys: a read looks into one at most. What is too much for this level moves down, a file at a time.'] },
  { k: 'l2', y: 1.4, z: 3.1, d: 1.75, name: 'LEVEL 2', where: 'ON DISK', tip: ['Level 2', 'The largest level here: most records end up in it. With more data there are further levels below. Its files do not overlap either, so a read looks into one at most.'] },
  { k: 'blob', y: 3.6, z: 1.9, d: 3.6, x: -5.65, w: 2.7, name: 'BLOB FILES', where: 'ON DISK', tip: ['Blob files', 'Values of 512 bytes or more lie here, and not in the levels. They come straight from the memtable, one file each time it is full. The records in all levels only point to them, so merging files moves small records and seldom large values.'] }
];
const AT = {}; LAYERS.forEach((l, i) => { AT[l.k] = l; l.i = i; l.x = l.x || 0; l.w = l.w || WIDTH; l.open = [l.y, l.z, l.d, l.x, l.w]; l.shut = [.45 + (7 - i) * .42, 0, 4.6, 0, WIDTH]; });
let opened = 1; // the layers of a site lie on each other as a closed block (0), or apart from each other (1)
function open(e) { opened = e; for (const l of LAYERS) [l.y, l.z, l.d, l.x, l.w] = l.open.map((v, i) => l.shut[i] + (v - l.shut[i]) * e); APP.y = 8.4 + 5 * e; APP.z = -3.7 * e; }
const front = (s, g) => [siteX(s) + threadX(g), LAYERS[0].y + .5, LAYERS[0].z + .1];
const siteX = s => (s - 1) * GAP, keyX = u => (u - .5) * 6.9 - .4;                   // a key has the same x in every layer of files
const treeX = (g, t) => keyX((g + (t + .5) / 4) / 3), rowZ = i => AT.mem.z - .98 + i * .29;
const threadX = g => (g - 1) * 2.65, CARD = .4, newest = () => AT.log.z + AT.log.d / 2 - 1.12; // where the last entry of the log lies
const pod = n => [(n - 2) * 1.35, APP.y + .3, APP.z - .15];
const others = s => [0, 1, 2].filter(i => i !== s);
const client = (s, i) => [siteX(s) - 3.35 + i * 1.12, AT.net.y + .2, AT.net.z - .25], link = (s, to) => [siteX(s) + 1.15 + others(s).indexOf(to) * 1.85, AT.net.y + .2, AT.net.z - .25];
const thread = (s, g) => [siteX(s) + threadX(g), AT.cpu.y + .35, AT.cpu.z - .25], queueAt = (s, g, i) => [siteX(s) + threadX(g) - 1.02 + i * .29, AT.cpu.y + .25, AT.cpu.z - 1.13];
const writer = s => [siteX(s) - 2.65, AT.cpu.y + .2, AT.cpu.z + .57], storage = (s, i) => [siteX(s) - .5 + i * 1.63, AT.cpu.y + .2, AT.cpu.z + .57];
const FILES = { l0: { d: .25, h: .18, pitch: .3 }, l1: { d: .7, h: .3, pitch: .215 }, l2: { d: .62, h: .4, pitch: .172 } };
const fileZ = (k, f) => k === 'l0' ? AT.l0.z - .92 + f.slot * .29 : k === 'l1' ? AT.l1.z - .4 : AT.l2.z - .4;
const range = f => f.a === undefined ? [0, 1] : [f.a, f.b];
const blocksOf = (k, f) => { const [a, b] = range(f), n = Math.max(1, Math.round((b - a) * 6.9 / FILES[k].pitch)); return { a, b, n }; };

// ---- the parts of the renderer --------------------------------------------------------------------------------------
const BOX_VS = `#version 300 es
layout(location=0) in vec3 p; layout(location=1) in vec3 n; layout(location=2) in vec4 ic; layout(location=3) in vec4 is; layout(location=4) in vec4 il; layout(location=5) in vec3 ip;
uniform mat4 vp; out vec3 q; out vec3 nn; flat out vec4 fc; flat out vec4 fl; flat out vec3 sz; flat out float kind;
void main(){ sz=is.xyz; q=p*sz; nn=n; fc=ic; fl=il; kind=is.w; gl_Position=vp*vec4(ip+q,1.); }`;
const BOX_FS = `#version 300 es
precision highp float; in vec3 q; in vec3 nn; flat in vec4 fc; flat in vec4 fl; flat in vec3 sz; flat in float kind; uniform float px; out vec4 o;
void main(){
  vec3 a=abs(nn), d=sz*.5-abs(q), w=max(fwidth(q),1e-5)*px;
  float tone=a.y>.5?1.:a.z>.5?.76:.56;
  vec3 e=d/w+a*1e4; float edge=1.-smoothstep(.55,1.45,min(e.x,min(e.y,e.z)));
  vec3 c=fc.rgb*tone;
  if(kind>.5&&a.y<.5){ float s=abs(fract(q.y/.11+.25)-.5)*.11/w.y; c=mix(c,fl.rgb,.55*(1.-smoothstep(.4,1.2,s))); }
  float k=edge*fl.a; o=vec4(mix(c,fl.rgb,k),max(fc.a,k)); o.rgb*=o.a; }`;
const SEG_VS = `#version 300 es
layout(location=0) in vec2 p; layout(location=1) in vec4 a; layout(location=2) in vec4 b; layout(location=3) in vec4 c; layout(location=4) in vec2 dl;
uniform mat4 vp; uniform vec2 res; out vec4 col; out float along; out float side; flat out float dash; out float wd;
void main(){ vec4 A=vp*vec4(a.xyz,1.),B=vp*vec4(b.xyz,1.); vec2 u=A.xy/A.w*res,v=B.xy/B.w*res,t=v-u; float l=length(t); t=l>1e-4?t/l:vec2(1,0);
  float w=mix(a.w,b.w,p.x)+1.; vec4 P=mix(A,B,p.x); P.xy+=vec2(-t.y,t.x)*p.y*w/res*P.w; P.z-=.0006*P.w; gl_Position=P; col=c; along=dl.y+p.x*distance(a.xyz,b.xyz); dash=dl.x; side=p.y*w; wd=w; }`;
const SEG_FS = `#version 300 es
precision highp float; in vec4 col; in float along; in float side; flat in float dash; in float wd; out vec4 o;
void main(){ float a=col.a*(1.-smoothstep(wd-1.6,wd,abs(side))); if(dash>0.&&fract(along/dash)>.5) discard; o=vec4(col.rgb*a,a); }`;
const TXT_VS = `#version 300 es
layout(location=0) in vec4 p; layout(location=1) in vec2 uv; layout(location=2) in vec4 c; uniform mat4 vp; out vec2 t; out vec4 col; void main(){ t=uv; col=c; gl_Position=vp*vec4(p.xyz,1.); gl_Position.z-=.0004*gl_Position.w; }`;
const TXT_FS = `#version 300 es
precision highp float; in vec2 t; in vec4 col; uniform sampler2D s; out vec4 o; void main(){ float a=texture(s,t).a*col.a; o=vec4(col.rgb*a,a); }`;

const BOX = 14, SEG = 14;
class Painter {
  constructor(canvas) {
    const gl = this.gl = canvas.getContext('webgl2', { antialias: true, alpha: false, powerPreference: 'low-power' }); if (!gl) throw new Error('no WebGL 2');
    this.canvas = canvas; this.boxes = new Float32Array(BOX * 6000); this.nb = 0; this.clear = new Float32Array(BOX * 400); this.nc = 0; this.segs = new Float32Array(SEG * 3000); this.ns = 0; this.words = []; this.nw = 0; this.init();
  }
  program(vs, fs) {
    const gl = this.gl, p = gl.createProgram();
    for (const [t, src] of [[gl.VERTEX_SHADER, vs], [gl.FRAGMENT_SHADER, fs]]) { const s = gl.createShader(t); gl.shaderSource(s, src); gl.compileShader(s); if (!gl.getShaderParameter(s, gl.COMPILE_STATUS) && !gl.isContextLost()) throw new Error(gl.getShaderInfoLog(s)); gl.attachShader(p, s); }
    gl.linkProgram(p); const u = {}; for (const n of ['vp', 'px', 'res', 's']) u[n] = gl.getUniformLocation(p, n); return { p, u };
  }
  init() {
    const gl = this.gl; this.box = this.program(BOX_VS, BOX_FS); this.seg = this.program(SEG_VS, SEG_FS); this.txt = this.program(TXT_VS, TXT_FS);
    const v = []; for (let a = 0; a < 3; a++) for (const s of [-1, 1]) { const n = [0, 0, 0]; n[a] = s; const b = (a + 1) % 3, c = (a + 2) % 3; for (const [i, j] of [[-1, -1], [1, -1], [1, 1], [-1, -1], [1, 1], [-1, 1]]) { const p = [0, 0, 0]; p[a] = s * .5; p[b] = i * .5; p[c] = j * .5; v.push(...p, ...n); } }
    const buf = data => { const b = gl.createBuffer(); gl.bindBuffer(gl.ARRAY_BUFFER, b); if (data) gl.bufferData(gl.ARRAY_BUFFER, new Float32Array(data), gl.STATIC_DRAW); return b; };
    const attr = (i, n, stride, off, each) => { gl.enableVertexAttribArray(i); gl.vertexAttribPointer(i, n, gl.FLOAT, false, stride * 4, off * 4); if (each) gl.vertexAttribDivisor(i, 1); };
    this.bv = gl.createVertexArray(); gl.bindVertexArray(this.bv); buf(v); attr(0, 3, 6, 0); attr(1, 3, 6, 3); this.bb = buf(); attr(5, 3, BOX, 0, 1); attr(3, 4, BOX, 3, 1); attr(2, 4, BOX, 7, 1); attr(4, 3, BOX, 11, 1);
    this.sv = gl.createVertexArray(); gl.bindVertexArray(this.sv); buf([0, -1, 1, -1, 1, 1, 0, -1, 1, 1, 0, 1]); attr(0, 2, 2, 0); this.sb = buf(); attr(1, 4, SEG, 0, 1); attr(2, 4, SEG, 4, 1); attr(3, 4, SEG, 8, 1); attr(4, 2, SEG, 12, 1);
    this.tv = gl.createVertexArray(); gl.bindVertexArray(this.tv); this.tb = buf(); attr(0, 3, 9, 0); attr(1, 2, 9, 3); attr(2, 4, 9, 5); gl.bindVertexArray(null);
    this.tex = gl.createTexture(); this.letters();
  }
  letters() { // the letters of the texts that lie in the scene; the font gives all of them the same width
    const c = document.createElement('canvas'), x = c.getContext('2d'), S = 64, h = 90; c.width = c.height = 1024; this.glyphs = {};
    x.textBaseline = 'middle'; x.fillStyle = '#fff'; x.font = `500 ${S}px "JetBrains Mono", ui-monospace, Menlo, monospace`; const w = x.measureText('M').width, step = Math.ceil(w) + 8; this.advance = w / h;
    for (let i = 33, n = 0; i < 127; i++, n++) { const u = 4 + n % Math.floor(1016 / step) * step, v = Math.floor(n / Math.floor(1016 / step)) * h; x.fillText(String.fromCharCode(i), u, v + h / 2); this.glyphs[String.fromCharCode(i)] = [u / 1024, v / 1024, (u + w) / 1024, (v + h) / 1024]; }
    const gl = this.gl; gl.bindTexture(gl.TEXTURE_2D, this.tex); gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, gl.RGBA, gl.UNSIGNED_BYTE, c); gl.generateMipmap(gl.TEXTURE_2D);
    gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.LINEAR_MIPMAP_LINEAR); const af = gl.getExtension('EXT_texture_filter_anisotropic'); if (af) gl.texParameterf(gl.TEXTURE_2D, af.TEXTURE_MAX_ANISOTROPY_EXT, 8);
  }
  begin() { this.nb = this.nc = this.ns = 0; this.words.length = 0; }
  // (x, z) is the middle and y the underside. `line` is the colour of the outline.
  put(x, y, z, w, h, d, c, line, alpha, kind) {
    const see = alpha !== undefined && alpha < 1, a = see ? this.clear : this.boxes, n = see ? this.nc : this.nb; if ((n + 1) * BOX > a.length) return; if (see) this.nc++; else this.nb++;
    a.set([x, y + h / 2, z, w, h, d, kind || 0, c[0], c[1], c[2], see ? alpha : 1, line[0], line[1], line[2]], n * BOX);
  }
  line(a, b, c, alpha, w, dash, w2, from) { if ((this.ns + 1) * SEG > this.segs.length || alpha <= .004) return; const k = this.ratio; this.segs.set([a[0], a[1], a[2], w * k, b[0], b[1], b[2], (w2 === undefined ? w : w2) * k, c[0], c[1], c[2], alpha, dash || 0, from || 0], this.ns++ * SEG); }
  // Text on a plate, read from the front: its left end (or right, or middle) and its baseline's z.
  text(t, x, y, z, h, c, alpha, align) {
    if (h * this.scale < 9 * this.ratio || alpha <= .02) return; const w = h * this.advance; x -= w * t.length * (align || 0); // too small to read is left out
    for (const l of t) { const g = this.glyphs[l]; if (g) for (const [i, j] of [[0, 0], [1, 0], [1, 1], [0, 0], [1, 1], [0, 1]]) this.words.push(x + i * w, y, z - h * (1 - j), i ? g[2] : g[0], j ? g[3] : g[1], c[0], c[1], c[2], alpha); x += w; }
  }
  draw(vp) {
    const gl = this.gl, W = this.canvas.width, H = this.canvas.height; gl.viewport(0, 0, W, H); gl.clearColor(BG[0], BG[1], BG[2], 1); gl.enable(gl.DEPTH_TEST); gl.depthMask(true); gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT); gl.enable(gl.BLEND); gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
    const boxes = (data, n) => { gl.bindVertexArray(this.bv); gl.bindBuffer(gl.ARRAY_BUFFER, this.bb); gl.bufferData(gl.ARRAY_BUFFER, data.subarray(0, n * BOX), gl.DYNAMIC_DRAW); gl.vertexAttrib4f(4, 0, 0, 0, 1); gl.useProgram(this.box.p); gl.uniformMatrix4fv(this.box.u.vp, false, vp); gl.uniform1f(this.box.u.px, Math.max(1, this.ratio * .75)); gl.drawArraysInstanced(gl.TRIANGLES, 0, 36, n); };
    boxes(this.boxes, this.nb); gl.depthMask(false);
    gl.useProgram(this.txt.p); gl.bindVertexArray(this.tv); gl.bindBuffer(gl.ARRAY_BUFFER, this.tb); gl.bufferData(gl.ARRAY_BUFFER, new Float32Array(this.words), gl.DYNAMIC_DRAW); gl.bindTexture(gl.TEXTURE_2D, this.tex); gl.uniform1i(this.txt.u.s, 0); gl.uniformMatrix4fv(this.txt.u.vp, false, vp); gl.drawArrays(gl.TRIANGLES, 0, this.words.length / 9);
    if (this.nc) boxes(this.clear, this.nc);
    gl.useProgram(this.seg.p); gl.bindVertexArray(this.sv); gl.bindBuffer(gl.ARRAY_BUFFER, this.sb); gl.bufferData(gl.ARRAY_BUFFER, this.segs.subarray(0, this.ns * SEG), gl.DYNAMIC_DRAW); gl.uniformMatrix4fv(this.seg.u.vp, false, vp); gl.uniform2f(this.seg.u.res, W, H); gl.drawArraysInstanced(gl.TRIANGLES, 0, 6, this.ns);
    gl.depthMask(true); gl.bindVertexArray(null);
  }
}

// ---- the camera -----------------------------------------------------------------------------------------------------
const PACE = 1.6; // how fast it all goes at 1x
const FOV = 4 * Math.PI / 180; // so narrow that parallel lines stay parallel, as in an isometric drawing
function camera(c, aspect) {
  const cy = Math.cos(c.yaw), sy = Math.sin(c.yaw), cp = Math.cos(c.pitch), sp = Math.sin(c.pitch), tan = Math.tan(FOV / 2), dist = Math.max(c.h, c.w / aspect) / 2 / tan;
  const f = [-sy * cp, -sp, -cy * cp], r = [cy, 0, -sy], u = [-sy * sp, cp, -cy * sp], shift = (c.side || 0) * Math.max(c.h * aspect, c.w), eye = [0, 1, 2].map(i => c.at[i] - f[i] * dist - r[i] * shift), dot = (a, b) => a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
  const n = dist - 60, far = dist + 60, A = (far + n) / (n - far), B = 2 * far * n / (n - far), sx = 1 / tan / aspect, s = 1 / tan;
  return { eye, f, r, u, tan, aspect, vp: new Float32Array([r[0] * sx, u[0] * s, -f[0] * A, f[0], r[1] * sx, u[1] * s, -f[1] * A, f[1], r[2] * sx, u[2] * s, -f[2] * A, f[2], -dot(r, eye) * sx, -dot(u, eye) * s, dot(f, eye) * A + B, -dot(f, eye)]) };
}
function project(cam, p, W, H) { const m = cam.vp, w = m[3] * p[0] + m[7] * p[1] + m[11] * p[2] + m[15]; return [(m[0] * p[0] + m[4] * p[1] + m[8] * p[2] + m[12]) / w * W / 2 + W / 2, H / 2 - (m[1] * p[0] + m[5] * p[1] + m[9] * p[2] + m[13]) / w * H / 2]; }

const LIVE = { name: 'Live', t: 'All of it at once', p: 'The same cluster with many requests at a time, simulated in your browser. Take a site offline and see what happens. Point at anything to see what it is, and click to look closer.', cam: { at: [-1, 7.1, .2], w: 38.5, h: 20 } };

// ---- the view -------------------------------------------------------------------------------------------------------
root.ZetaView = function (el) {
  const $ = s => el.querySelector(s), $$ = s => [...el.querySelectorAll(s)], canvas = $('canvas'), stage = $('.stage'), over = $('.over'), tip = $('.tip'), still = matchMedia('(prefers-reduced-motion:reduce)').matches;
  let paint; try { paint = new Painter(canvas); } catch (e) { el.classList.add('flat'); $('.sorry').hidden = false; }

  // `list` has the steps that the open story has at this level, `k` is the current one, and `t` how many seconds of it have passed.
  let view = 'write', story = STORIES.write, level = 1, list = [], k = 0, t = 0, playing = false, speed = 1, seen = false, last = 0, hover = null, W = 0, H = 0;
  const cam = { at: [0, 12.9, -4.2], w: 13, h: 9, yaw: -.22, pitch: .57, side: 0 }, turn = { yaw: 0, pitch: 0, zoom: 1 };
  const power = [0, 1, 2].map(() => LAYERS.map(() => 0)), here = [0, 0, 0]; let appPower = 0, jump = true;

  // ---- text over the picture: made anew for each frame, from elements that are used again ----
  const pool = []; let tags = [];
  const tag = (p, text, kind, color, alpha) => { if (text) tags.push({ p, text, kind: kind || '', color, alpha: alpha === undefined ? 1 : alpha }); };
  function overlay(c) {
    const used = [];
    tags.forEach((g, i) => {
      let e = pool[i]; if (!e) { e = pool[i] = document.createElement('span'); over.appendChild(e); }
      const cls = 'tag3 ' + g.kind; if (e.className !== cls) e.className = cls; if (e.textContent !== g.text) e.textContent = g.text; e.style.opacity = g.alpha; e.style.setProperty('--c', g.color ? `rgb(${g.color.map(v => Math.round(v * 255))})` : '');
      const w = g.text.length * 7 + 22, [x0, y] = project(c, g.p, W, H), out = x0 < -20 || x0 > W + 20 || y < -20 || y > H + 20; e.hidden = out; if (out) return; const x = W > w + 12 ? clamp(x0, w / 2 + 6, W - w / 2 - 6) : x0, first = g.kind.startsWith('info') ? -38 : g.kind === 'bad' ? -31 : -24; let dy = first; while (used.some(u => Math.abs(u[0] - x) < (u[2] + w) / 2 && Math.abs(u[1] - y - dy) < 25)) dy -= 25; used.push([x, y + dy, w]); e.style.setProperty('--stem', -dy - 13 + 'px');
      e.style.transform = `translate(${x.toFixed(1)}px,${(y + dy).toFixed(1)}px) translate(-50%,-50%)`;
    });
    for (let i = tags.length; i < pool.length; i++) pool[i].hidden = true;
    buttons.forEach((b, i) => { b.hidden = view !== 'live'; if (b.hidden) return; const [x, y] = project(c, [siteX(i) + 2.9, 0, 5.4], W, H); if (b.hidden = x < 0 || x > W || y < 0 || y > H) return; const half = b.offsetWidth / 2 + 6; b.style.transform = `translate(${clamp(x, half, W - half).toFixed(1)}px,${y.toFixed(1)}px) translate(-50%,-50%)`; });
    const a = hover && about(hover); tip.hidden = !a; stage.classList.toggle('aim', !!a && hover.kind !== 'field'); if (!a) return;
    const [b, l, m] = tip.children; if (b.textContent !== a.t) b.textContent = a.t; if (l.textContent !== a.p) l.textContent = a.p; m.hidden = hover.kind === 'field'; m.textContent = touch ? 'Tap again to look closer' : 'Click to look closer';
    let x0 = 1e9, x1 = -1e9, y0 = 1e9, y1 = -1e9; for (let i = 0; i < 8; i++) { const [x, y] = project(c, [hover.x + (i & 1 ? .5 : -.5) * hover.w, hover.y + (i & 2 ? hover.h : 0), hover.z + (i & 4 ? .5 : -.5) * hover.d], W, H); x0 = Math.min(x0, x); x1 = Math.max(x1, x); y0 = Math.min(y0, y); y1 = Math.max(y1, y); }
    const w = tip.offsetWidth, h = tip.offsetHeight, over_ = y0 - h - 12, under = y1 + 12; let x = (x0 + x1) / 2 - w / 2, y = over_ > 6 ? over_ : under; if (over_ <= 6 && under + h > H - 6 && mouse) { x = mouse.x + 18 + w > W ? mouse.x - w - 18 : mouse.x + 18; y = mouse.y + 18; }
    tip.style.left = clamp(x, 8, Math.max(8, W - w - 8)) + 'px'; tip.style.top = clamp(y, 6, Math.max(6, H - h - 6)) + 'px';
  }

  // ---- drawing a site: `w` says what is in it, as world() in cluster-stories.js does ----
  const faint = .13, dim = (c, p) => mix(mix(BG, c, faint), c, p);
  function plate(s, l, p) {
    const on = hover && hover.id === 'layer' + s + l.k, x = siteX(s) + l.x, side = l.open[3] !== 0;
    const h = .14 + .2 * (1 - opened); paint.put(x, l.y - h, l.z, l.w, h, l.d, mix(BG, on ? mix(PLATE, ACC, .1) : PLATE, .35 + .65 * p), dim(on ? PAPER : mix(LINE, MUTE, .25 * p), Math.max(p, .25)));
    slab[s * 8 + l.i] = part('layer' + s + l.k, 'layer', l.k, s, x, l.y - h, l.z, l.w, h, l.d, l);
    if (opened > .6) { paint.text(l.name, x - l.w / 2 + .15, l.y + .01, l.z + l.d / 2 - (side ? .42 : .03), .46, PAPER, .12 + .8 * p); paint.text(l.where, side ? x - l.w / 2 + .15 : x + l.w / 2 - .2, l.y + .01, l.z + l.d / 2 - .03, .4, MUTE, .08 + .7 * p, side ? 0 : 1); }
  }
  function tile(x, y, z, w, d, h, c, p, text, busy, sub) { // something that works: it lights up while it does
    busy = clamp(busy || 0); paint.put(x, y, z, w, h, d, dim(mix(mix(PLATE, c, .1), c, busy * .75), p), dim(mix(mix(LINE, c, .45), PAPER, busy * .5), p));
    const ink = busy > .5 ? BG : PAPER; if (p > .3) { paint.text(text, x, y + h + .012, z + (sub ? .02 : .15), sub ? .42 : .3, ink, .92 * p, .5); if (sub) paint.text(sub, x, y + h + .012, z + .38, .32, busy > .5 ? BG : MUTE, .9 * p, .5); }
  }
  function site(w) {
    const s = w.s, x = siteX(s), P = power[s], z0 = -5, z1 = 5.9, edge = w.up ? LINE : BAD, best = Math.max(...P), G = WIDTH + 1.2 + BESIDE * opened, gx = x - BESIDE * opened / 2;
    paint.put(gx, -.12, (z0 + z1) / 2, G, .12, z1 - z0, mix(BG, w.up ? PLATE : BAD, w.up ? .45 : .06), dim(edge, w.up ? .4 + .4 * best : 1));
    part('site' + s, 'site', 'l2', s, gx, -.12, (z0 + z1) / 2, G, .12, z1 - z0, w);
    paint.text('SITE ' + SITE[s], gx - G / 2 + .3, .02, z1 - .1, .72, w.up ? PAPER : BAD, .35 + .6 * best); if (!w.up) paint.text('OFFLINE', x + WIDTH / 2 + .3, .02, z1 - .1, .72, BAD, .95, 1);
    LAYERS.forEach((a, i) => { const b = i < 6 && LAYERS[i + (i === 2 ? 2 : 1)]; plate(s, a, w.up ? P[i] : 0); if (!a.open[3]) for (const q of [-1, 1]) { const X = x + q * (WIDTH / 2 - .02); paint.line([X, a.y - .14, a.z - a.d / 2 + .05], b ? [X, b.y, b.z - b.d / 2 + .05] : [X, 0, a.z - a.d / 2 + .05], LINE, .55, .6, .22); } });
    if (w.up && opened > .6) for (const k of ['l0', 'l1', 'l2']) { const a = AT[k], b = AT.blob; paint.line([x - WIDTH / 2, a.y - .07, a.z], [x + b.x + b.w / 2, b.y - .07, clamp(a.z, b.z - 1.2, b.z + 1.2)], MUTE, .15 + .65 * Math.min(P[a.i], P[b.i]), 1, .16); } // records point to large values
    if (opened < .6) { // from outside, one sees whose data it leads
      for (let g = 0; g < 3; g++) { const q = front(s, g), L = w.up ? w.lead[g] : 0, c = COLOR[g], p = w.up ? P[0] : 0, y = LAYERS[0].y; paint.put(q[0], y, q[2], 2.4, .14 + .3 * L, 2.2, dim(mix(mix(PLATE, c, .12), c, L * .85), p), dim(mix(c, PAPER, L * .4), p)); part('copy' + s + g, 'copy', 'cpu', s, q[0], y, q[2], 2.4, .14 + .3 * L, 2.2, { g, lead: L > .5 }); if (p > .3) { paint.text(NAMES[g], q[0], y + .155 + .3 * L, q[2] + .15, .56, L > .5 ? BG : PAPER, .95 * p, .5); paint.text(L > .5 ? 'leads' : 'copy', q[0], y + .155 + .3 * L, q[2] + .65, .42, L > .5 ? BG : MUTE, .9 * p, .5); } }
      return;
    }
    const up = w.up ? 1 : 0; network(w, s, P[0] * up); threads(w, s, P[1] * up); memtable(w, s, x, P[2] * up); logs(w, s, x, w.up ? P[3] : 0); files(w, s, x, i => w.up ? P[i] : 0);
  }
  function network(w, s, p) {
    for (let i = 0; i < 3; i++) { const [x, y, z] = client(s, i); tile(x, y - .2, z, 1.04, .75, .16, PAPER, p, 'client' + (i + 1), (w.tasks[i] || 0) * .5); part('client' + s + i, 'client', 'net', s, x, y - .2, z, 1.04, .16, .75, i, slab[s * 8]); }
    for (const o of others(s)) { const [x, y, z] = link(s, o); tile(x, y - .2, z, 1.7, .75, .16, MUTE, p, 'to site ' + SITE[o], 0); part('link' + s + o, 'link', 'net', s, x, y - .2, z, 1.7, .16, .75, o, slab[s * 8]); }
  }
  function threads(w, s, p) {
    for (let g = 0; g < 3; g++) {
      const [x, , z] = thread(s, g), y = AT.cpu.y, L = w.lead[g], v = w.vote[g], c = v ? VOTE : COLOR[g], h = .1 + .12 * L, busy = clamp(w.busy[g]), body = mix(mix(PLATE, c, v ? .4 : .1), c, Math.max(L * .8, busy * .45)), ink = L > .5 || v ? BG : PAPER;
      paint.put(x, y, z, 2.4, h, .85, dim(body, p), dim(mix(mix(LINE, c, .7), PAPER, Math.max(busy * .8, L * .3)), p)); const T = part('thread' + s + g, 'thread', 'cpu', s, x, y, z, 2.4, h, .85, { g, lead: L > .5, vote: v, busy: busy > .5 }, slab[s * 8 + 1]);
      if (p > .3) { paint.text(NAMES[g], x, y + h + .012, z + .04, .44, ink, .95 * p, .5); paint.text(v ? 'asks for votes' : L > .5 ? 'leads' : 'has a copy', x, y + h + .012, z + .38, .33, L > .5 || v ? BG : MUTE, .85 * p, .5); }
      paint.put(x, y, z - .88, 2.4, .04, .32, dim(PLATE, p), dim(LINE, p)); part('queue' + s + g, 'queue', 'cpu', s, x, y, z - .88, 2.4, .2, .32, { g, n: Math.min(8, w.queue[g]) }, T); for (let i = 0; i < 8; i++) { const q = queueAt(s, g, i), full = i < w.queue[g]; if (full) paint.put(q[0], y + .04, q[2], .22, .16, .24, dim(c, p), dim(PAPER, p)); }
    }
    let q = writer(s); tile(q[0], AT.cpu.y, q[2], 2.4, .52, .16, PAPER, p, 'log writer', w.writer); part('writer' + s, 'writer', 'cpu', s, q[0], AT.cpu.y, q[2], 2.4, .16, .52, { busy: w.writer, log: w.log }, slab[s * 8 + 1]);
    for (let i = 0; i < 3; i++) { q = storage(s, i); tile(q[0], AT.cpu.y, q[2], 1.5, .52, .16, ACC, p, 'storage ' + (i + 1), w.storage[i]); part('storage' + s + i, 'storage', 'cpu', s, q[0], AT.cpu.y, q[2], 1.5, .16, .52, { i, busy: w.storage[i] }, slab[s * 8 + 1]); }
  }
  const row = (x, z, y, h, g, r, p) => { paint.put(x, y, z, .5, h, .24, dim(mix(mix(PLATE, COLOR[g], .72), PAPER, (r.hot || 0) * .55), p), dim(mix(mix(BG, COLOR[g], .4), PAPER, r.hot || 0), p)); if (r.k && p > .3) paint.text(r.k, x, y + h + .008, z + .115, .24, BG, .95 * p, .5); };
  function memtable(w, s, x, p) {
    const y = AT.mem.y;
    for (let g = 0; g < 3; g++) for (let i = 0; i < 4; i++) {
      const X = x + treeX(g, i); paint.put(X, y, AT.mem.z - .3, .54, .04, 1.74, dim(mix(PLATE, COLOR[g], .1), p), dim(mix(LINE, COLOR[g], .3), p)); const T = part('tree' + s + g + i, 'tree', 'mem', s, X, y, AT.mem.z - .3, .54, .04, 1.74, { g, n: w.mem[g * 4 + i].length }, slab[s * 8 + 2]);
      let at = 0; for (const r of w.mem[g * 4 + i]) { const n = r.row === undefined ? at : r.row, e = r.p === undefined ? 1 : r.p; at += e; if (e > .02) { row(X, rowZ(n), y + .04, (r.h || .14) * e, g, r, p); if (r.k && e > .5) part('row' + s + g + '-' + r.i, 'row', 'mem', s, X, y + .04, rowZ(n), .5, .14, .24, { g, i: r.i }, T); else if (!r.k) T.h = Math.max(T.h, .04 + (r.h || .14)); } }
    }
    if (w.fall) { // a full memtable on its way to a file
      const f = w.fall, z1 = fileZ('l0', f);
      for (let g = 0; g < 3; g++) for (let i = 0; i < 4; i++) f.mem[g * 4 + i].forEach((r, n) => { const u = (g + (r.i === undefined ? (r.row + .5) / 6 : where(r.i))) / 3, o = ease(f.e * 1.6 - u * .6); if (o >= 1) return; const X = x + treeX(g, i), z = rowZ(r.row === undefined ? n : r.row); row(X + (x + keyX(u) - X) * o, z + (z1 - z) * o + .5 * Math.sin(o * Math.PI), AT.mem.y + .05 + (AT.l0.y - AT.mem.y) * o, .14, g, r, 1); });
    }
  }
  const cardZ = (w, i) => { let n = 0; for (let j = i + 1; j < w.log.length; j++) n += w.log[j].p; return newest() - (w.head === undefined ? n : w.head - w.log[i].lsn) * CARD; };
  function logs(w, s, x, p) { // the newest entry is in front
    const y = AT.log.y, X = x + AT.log.x, z0 = AT.log.z - AT.log.d / 2 + .1, z1 = newest() + .26; paint.put(X, y, (z0 + z1) / 2, 2.5, .04, z1 - z0, dim(mix(PLATE, PAPER, .04), p), dim(LINE, p));
    w.log.forEach((e, i) => {
      const z = cardZ(w, i); if (z < z0 + .15 || z > z1) return; const c = e.kept ? COLOR[e.g] : mix(PLATE, COLOR[e.g], .3), white = 1 - e.synced, h = .16 * e.p;
      paint.put(X, y + .04, z, 2.4, h, .34, dim(mix(e.minor ? mix(PLATE, c, .4) : c, PAPER, white), p), dim(white > .5 ? PAPER : mix(BG, c, .5), p)); if (e.p > .5) part('card' + s + e.g + '-' + e.n + e.op, 'card', 'log', s, X, y + .04, z, 2.4, h, .34, e, slab[s * 8 + 3]);
      if (p > .3 && e.p > .5) { const ink = e.kept && !e.minor || white > .5 ? BG : MUTE; paint.text('#' + e.n, X - 1.12, y + .05 + h, z + .11, .27, ink, p); paint.text(e.op, X + 1.12, y + .05 + h, z + .11, .27, ink, .95 * p, 1); }
    });
  }
  const group = u => clamp(Math.floor(u * 3), 0, 2);
  function files(w, s, x, P) {
    const m = w.merge, at = m ? m.a + (m.b - m.a) * m.e : 0;
    const old = u => u < at ? 0 : 1, fresh = u => u < at ? 1 + clamp(1 - (at - u) * 9) * .6 : 0;
    const file = (k, f, shade) => {
      const p = P(AT[k].i), F = FILES[k], y = AT[k].y, z = fileZ(k, f), { a, b, n } = blocksOf(k, f), grow = f.grow === undefined ? 1 : f.grow;
      paint.put(x + keyX((a + b) / 2), y, z, (b - a) * 6.9 - .05, .05, F.d + .04, dim(mix(PLATE, PAPER, .06), p), dim(mix(LINE, PAPER, .2), p)); const id = s + k + (f.id || '') + '-' + Math.round(a * 1e4), B = { a, b, n }, L = part('file' + id, 'file', k, s, x + keyX((a + b) / 2), y, z, (b - a) * 6.9 - .05, .05, F.d + .04, { f, b: B }, slab[s * 8 + AT[k].i]);
      for (let i = 0; i < n; i++) {
        const u = a + (i + .5) * (b - a) / n; if (grow < 1 && u > grow * 1.6 - .3) continue; const v = shade ? shade(u) : 1; if (v <= 0) continue; const g = group(u), j = Math.abs(Math.sin((u * 91.7 + z) * 43.3)), share = f.share ? .55 + .05 * f.share[g] : 1;
        paint.put(x + keyX(u), y + .05, z, (b - a) * 6.9 / n * .84, F.h * (.75 + .25 * j) * share, F.d - .04, dim(mix(mix(PLATE, COLOR[g], .55 + .25 * j), PAPER, v > 1 ? v - 1 : 0), p), dim(mix(BG, COLOR[g], .8), p));
        part('block' + id + '-' + i, 'block', k, s, x + keyX(u), y + .05, z, (b - a) * 6.9 / n * .84, F.h * (.75 + .25 * j) * share, F.d - .04, { f, b: B, j: i }, L);
      }
      if (shade || grow < 1) return; for (const i of [0, 1]) { const q = metaBox(s, k, f, i); paint.put(q.x, y, q.z, q.w, .1, q.d, dim(mix(PLATE, i ? FILTER : PAPER, .55), p), dim(i ? FILTER : PAPER, p * .8)); part((i ? 'filter' : 'index') + id, i ? 'filter' : 'index', k, s, q.x, y, q.z, q.w, .1, q.d, { f, b: B }, L); }
    };
    for (const f of w.l0) file('l0', f, m && m.level === 0 && m.inputs.includes(f) ? old : null);
    for (const f of w.l1) file('l1', f, m && (m.level === 0 || m.inputs.includes(f)) ? old : null);
    for (const f of w.l2) file('l2', f, m && m.level === 1 && f.b > m.a + 1e-9 && f.a < m.b - 1e-9 ? old : null);
    if (m) { // the merge goes through the keys once, from left to right
      const A = m.level ? 'l1' : 'l0', B = m.level ? 'l2' : 'l1', X = x + keyX(at), za = m.level ? fileZ('l1') : AT.l0.z - .4, zb = fileZ(B), p = P(AT[B].i);
      for (const f of m.out) { const F = FILES[B], { a, b, n } = blocksOf(B, f); for (let i = 0; i < n; i++) { const u = a + (i + .5) * (b - a) / n, v = fresh(u); if (v > 0) part('block' + s + B + '-' + Math.round(a * 1e4) + '-' + i, 'block', B, s, x + keyX(u), AT[B].y + .05, zb, (b - a) * 6.9 / n * .84, F.h, F.d - .04, { f, b: { a, b, n }, j: i }, slab[s * 8 + AT[B].i]); if (v > 0) paint.put(x + keyX(u), AT[B].y + .05, zb, (b - a) * 6.9 / n * .84, F.h, F.d - .04, dim(mix(mix(PLATE, COLOR[group(u)], .7), PAPER, v - 1), p), dim(mix(BG, COLOR[group(u)], .8), p)); } if (m.e >= 1) for (const i of [0, 1]) { const q = metaBox(s, B, f, i); paint.put(q.x, AT[B].y, q.z, q.w, .1, q.d, dim(mix(PLATE, i ? FILTER : PAPER, .55), p), dim(i ? FILTER : PAPER, p * .8)); } }
      if (m.e > 0 && m.e < 1) { part('merge' + s, 'merge', B, s, X, AT[B].y + .02, zb, .16, .7, 1, null, slab[s * 8 + AT[B].i]); paint.put(X, AT[A].y + .02, za, .05, .7, m.level ? 1 : 1.6, PAPER, PAPER, .3 * p); paint.put(X, AT[B].y + .02, zb, .05, .7, 1, PAPER, PAPER, .3 * p); arrow([X, AT[A].y - .16, AT[A].z + .2], [X, AT[B].y + .85, zb - .1], PAPER, .9 * p, 1.4); }
    }
    const p = P(AT.blob.i); w.blobs.forEach((b, i) => { const q = blobAt(s, i), e = b.p === undefined ? 1 : b.p; if (e > .01) paint.put(q[0], AT.blob.y, q[2], .66, (.2 + .42 * b.size) * e, .66, dim(mix(PLATE, MUTE, .3), p), dim(mix(MUTE, PAPER, 1 - e), p), 1, 1); if (e > .5) part('blob' + s + i, 'blob', 'blob', s, q[0], AT.blob.y, q[2], .66, .2 + .42 * b.size, .66, i, slab[s * 8 + 7]); });
  }
  function arrow(a, b, c, alpha, w) { const d = [0, 1, 2].map(i => b[i] - a[i]), l = Math.hypot(...d) || 1, n = Math.min(.42 + w * .03, l), m = b.map((v, i) => v - d[i] / l * n); paint.line(a, m, c, alpha, w, 0); paint.line(m, b, c, alpha, w * 2.6 + 2, 0, 0); }

  // ---- places inside a site, as boxes ----
  const blobAt = (s, i) => [siteX(s) + AT.blob.x + (i % 3 - 1) * .82, AT.blob.y + .6, AT.blob.z - 1.3 + Math.floor(i / 3) * .82];
  const fileBox = (s, k, f) => { const [a, b] = range(f), F = FILES[k]; return { x: siteX(s) + keyX((a + b) / 2), y: AT[k].y, z: fileZ(k, f), w: (b - a) * 6.9, h: F.h + .12, d: F.d + .1 }; };
  const metaBox = (s, k, f, i) => { if (k === 'l0') return { x: siteX(s) + 3.3 + i * .42, y: AT.l0.y, z: fileZ(k, f), w: .36, h: .16, d: .25 }; const [a, b] = range(f), w = (b - a) * 6.9 - .08; return { x: siteX(s) + keyX((a + b) / 2) + (i - .5) * w / 2, y: AT[k].y, z: fileZ(k, f) + FILES[k].d / 2 + .17, w: w / 2 - .05, h: .16, d: .2 }; };
  const blockBox = (s, k, f, g, i) => { const { a, b, n } = blocksOf(k, f), u = (g + where(i)) / 3, w = (b - a) / n, j = clamp(Math.floor((u - a) / w), 0, n - 1), F = FILES[k]; return { x: siteX(s) + keyX(a + (j + .5) * w), y: AT[k].y + .03, z: fileZ(k, f), w: w * 6.9 * .95, h: F.h + .08, d: F.d, get rows() { return found().rows; }, get hi() { return found().hi; } }; function found() { const l = records(k, f, a + j * w, a + (j + 1) * w); return { rows: l.map(r => r.cells), hi: l.findIndex(r => r.g === g && r.i === i) }; } };
  const treeBox = (s, g, i) => ({ x: siteX(s) + treeX(g, i), y: AT.mem.y, z: AT.mem.z - .3, w: .6, h: .34, d: 1.84 });
  const top = b => [b.x, b.y + b.h, b.z];

  // Two places are joined by an arc. There and back run side by side.
  function route(a, b, rise) {
    const far = Math.abs(b[0] - a[0]), up = rise === undefined ? (far > GAP * 1.4 ? 2.4 : far > 5 ? .9 : .5) : rise, side = far > 5 && Math.abs(a[1] - b[1]) < .5 ? (b[0] > a[0] ? .16 : -.16) : 0;
    return q => [a[0] + (b[0] - a[0]) * q, a[1] + (b[1] - a[1]) * q + Math.sin(Math.PI * q) * up, a[2] + (b[2] - a[2]) * q + side];
  }
  function path(f, q, c, strong, back) { // a message on its way, `q` of it done
    const N = 24; let a = f(0), run = 0;
    for (let i = 1; i <= N; i++) { const b = f(i / N); if (i / N <= q) paint.line(a, b, c, strong ? .95 : .5, strong ? 2 : 1.1); else if (strong) paint.line(a, b, c, .4, 1, .3, undefined, run); run += Math.hypot(b[0] - a[0], b[1] - a[1], b[2] - a[2]); a = b; }
    const p = f(q), z = strong ? .32 : .22; paint.line(f(Math.max(0, q - .05)), p, c, 1, strong ? 8 : 5.5, 0, 0); const e = f(Math.max(0, q - .07)); paint.put(e[0], e[1] - z / 2, e[2], z * 1.25, z * .8, z, back ? mix(BG, c, .35) : c, back ? c : PAPER); return e;
  }
  function cross(p, a, r = .2) { for (const q of [-1, 1]) paint.line([p[0] - r, p[1] - r * q, p[2]], [p[0] + r, p[1] + r * q, p[2]], BAD, a, 2.2); } // it failed here
  function cables() { // the connections, whether or not something is on them
    const wire = (a, b, p) => { const f = route(a, b); let u = f(0); for (let i = 1; i <= 16; i++) { const v = f(i / 16); paint.line(u, v, MUTE, p, 1); u = v; } };
    for (let s = 0; s < 3; s++) for (let o = s + 1; o < 3; o++) { const p = Math.min(power[s][0] * here[s], power[o][0] * here[o]); if (p > .02 && !(drawn && (!drawn[s].up || !drawn[o].up))) wire(opened < .6 ? front(s, 2) : link(s, o), opened < .6 ? front(o, 0) : link(o, s), .3 * p); }
  }
  let drawn = null;

  // ---- parts: what is drawn and can be pointed at, or clicked. `up` is what a part belongs to ----
  let parts = [], mouse = null, focus = null, trail = [], resume = false;
  const part = (id, kind, k, s, x, y, z, w, h, d, v, up) => { const q = { id, kind, k, s, x, y, z, w, h, d, v, up }; parts.push(q); return q; };
  const slab = []; // the plate of each layer, by site

  // ---- what a story can ask for ----
  function telling() {
    const { st, of, kind } = list[k], u = clamp(t / st.dur), W3 = drawn = world(); const at = st.like === undefined ? of : st.like, done = kind === 'deep' ? 1 : u;
    const pr = (step, a, b) => at < step ? 0 : at > step ? 1 : clamp((done - a) / (b - a)), pulse = (step, a, b) => at !== step ? 0 : clamp((done - a) / .06) * clamp((b - done) / .06);
    let flown = 0; const lit = (c, b) => ({ hot: FILTER, good: OK })[c] || PAPER;
    const c = {
      k: at, u: done, W: W3, front, pr, pulse, pod, client, link, thread, queue: queueAt, writer, store: storage, top, up: (p, y) => [p[0], p[1] + y, p[2]], treeBox, block: blockBox, meta: metaBox, file: fileBox, blob: (s, i) => blobAt(s, i),
      trees: (s, g, i) => [siteX(s) + treeX(g, i), AT.mem.y + .3, AT.mem.z - .3],
      row: (s, g, i) => { const n = tree(key(g, i)); let at = 0; for (const r of W3[s].mem[g * 4 + n]) if (r.i < i) at++; return [siteX(s) + treeX(g, n), AT.mem.y + .2, rowZ(at)]; },
      card: s => [siteX(s) + AT.log.x + 1.05, AT.log.y + .22, newest()],
      fly(a, b, from, to, g, text, o) { // a message; its arrow stays, and once the step is over also what it said
        o = o || {}; const n = flown++, q = clamp((u - a) / (b - a)); if (q <= 0) return; const col = o.vote ? VOTE : COLOR[g], f = route(from, to, o.rise), high = p => Math.abs(p[1] - APP.y) < 1, far = high(from) || high(to) ? 'app' : Math.abs(from[0] - to[0]) > 5 ? 'peer' : '', about = { g, text, far, back: high(to) }, at = p => part('fly' + n, 'message', undefined, undefined, p[0], p[1] - .3, p[2], .6, .6, .6, about);
        if (q < 1) { const e = path(f, ease(q), col, true, o.back); at(e); tag(e, text, 'msg', col); return; }
        const c = o.fail ? BAD : col, m = f(.86); let v = f(0), run = 0; for (let i = 1; i <= 24; i++) { const x = f(i / 24 * (o.fail ? .97 : .86)); paint.line(v, x, c, o.fail ? .45 : .8, o.fail ? 1.4 : 2, o.fail ? .3 : 0, undefined, run); run += Math.hypot(x[0] - v[0], x[1] - v[1], x[2] - v[2]); v = x; }
        if (o.fail) { cross([f(1)[0], f(1)[1] + .3, f(1)[2]], .85); tag(f(1), o.fail, 'bad'); } else arrow(m, f(1), c, .95, 3.4);
        if (u >= 1 && text) { const p = f(.6); at(p); tag(p, text, 'msg', col); }
      },
      note(a, b, p, text, kind) { if (u < a || u > b) return; tag(p, text, 'info ' + (kind || ''), null, clamp((u - a) / .03 + (a <= 0 ? 1 : 0))); },
      frame(a, b, q, kind) { if (u < a || u > b) return; const col = lit(kind); paint.put(q.x, q.y - .02, q.z, q.w + .06, q.h + .1, q.d + .06, col, col, kind ? .3 : .12); },
      open(a, b, box, p, title, rows, hi) { const e = ease((u - a) / (b - a)); if (e <= 0) return; paint.line([box.x, box.y + box.h, box.z], [p[0] - 2.6 * e, p[1] + .1, p[2] - .3], PAPER, .5 * e, 1, .2); paint.line([box.x, box.y + box.h, box.z], [p[0] + 2.6 * e, p[1] + .1, p[2] - .3], PAPER, .5 * e, 1, .2); sheet(p, title, rows, rows.map((_, i) => i === hi ? 2 : 1), e, 5.4); },
      list(a, b, p, title, rows) { sheet(p, title, rows, rows.map((_, i) => u >= a + (b - a) * (i + .55) / rows.length ? 1 : 0), 1, 4.4); },
      table(p, title, rows, hi) { const e = ease(u * 1.6); sheet(p, title, rows, rows.map((_, i) => i === hi ? 2 : 1), e, 6.2); },
      strip: (p, title, fields, hi) => strip(p, title, fields, hi, ease(u * 1.6)), bits: (p, title, cells, marks, bad, says) => bits(p, title, cells, marks, bad, says, ease(u * 1.6)),
      index: (k, f, g, i) => { const b = blocksOf(k, f); return index(k, f, b, clamp(Math.floor(((g + where(i)) / 3 - b.a) / (b.b - b.a) * b.n), 0, b.n - 1)); },
      sweep(a, b, s, g, i0, i1) { // a scan: one place in each layer, all at the same key
        const q = clamp((u - a) / (b - a)), i = i0 + (i1 - i0) * q, x0 = siteX(s) + keyX((g + i0 / PEOPLE.length) / 3), x1 = siteX(s) + keyX((g + i / PEOPLE.length) / 3); for (const l of W3[s].mem.slice(g * 4, g * 4 + 4)) for (const r of l) if (r.i < i && r.i >= i0) r.hot = 1; if (q >= 1) return;
        const bar = (y, z, d) => { paint.put((x0 + x1) / 2, y + .02, z, Math.max(.02, x1 - x0), .5, d, COLOR[g], COLOR[g], .14); paint.put(x1, y + .02, z, .05, .62, d, PAPER, PAPER, .55); };
        bar(AT.l0.y, AT.l0.z - .78, .7); bar(AT.l1.y, fileZ('l1'), .9); bar(AT.l2.y, fileZ('l2'), .85); const m = treeX(g, 0) - .32, n = treeX(g, 3) + .32; paint.put(siteX(s) + (m + n) / 2, AT.mem.y, AT.mem.z - .3, n - m, .34, 1.86, PAPER, PAPER, .08);
      }
    };
    story.state(c); c.u = u; if (!focus || !focus.open || focus.kind === 'message') st.draw(c); return { W: W3, on: st.on.split(' '), sites: st.sites || (st.cam.w > 30 ? 'ABC' : st.on) /* from near, only the sites that take part */, cam: st.cam, e: kind === 'brief' ? st.e : 1 };
  }
  function strip(p, title, fields, hi, e) { // the parts of something, side by side, each as wide as its text
    const w = fields.map(f => Math.max(f[0].length * .13, f[1].length * .155) + .22), all = w.reduce((a, b) => a + b, 0) + .3; paint.put(p[0], p[1], p[2] + .35, all * e, .1, 1.9, PLATE, mix(LINE, PAPER, .4)); part('sheet', 'none', undefined, undefined, p[0], p[1], p[2] + .35, all, .1, 1.9); if (e < .9) return;
    paint.text(title, p[0] - all / 2 + .18, p[1] + .11, p[2] - .12, .36, MUTE, .9); let x = p[0] - all / 2 + .15;
    fields.forEach((f, i) => { const on = i === hi; paint.put(x + w[i] / 2, p[1] + .1, p[2] + .34, w[i] - .05, on ? .14 : .08, .62, on ? COLOR[1] : mix(PLATE, COLOR[1], .3), on ? PAPER : mix(BG, COLOR[1], .7)); part('field' + i + f[0], 'field', undefined, undefined, x + w[i] / 2, p[1] + .1, p[2] + .5, w[i] - .05, .14, .95, f[0]); paint.text(f[1], x + w[i] / 2, p[1] + (on ? .25 : .19), p[2] + .54, .36, on ? BG : PAPER, 1, .5); paint.text(f[0], x + w[i] / 2, p[1] + .11, p[2] + 1.04, .3, MUTE, .95, .5); x += w[i]; });
  }
  function bits(p, title, cells, marks, bad, says, e) { // bits of a filter: those that count stand out, and the one that says no
    const w = Math.min(.42, 9.4 / cells.length), all = w * cells.length + .4; paint.put(p[0], p[1], p[2] + .35, all * e, .1, 1.9, PLATE, mix(LINE, PAPER, .4)); part('sheet', 'none', undefined, undefined, p[0], p[1], p[2] + .35, all, .1, 1.9); if (e < .9) return; paint.text(title, p[0] - all / 2 + .18, p[1] + .11, p[2] - .12, .36, MUTE, .9);
    [...cells].forEach((v, i) => { const on = marks.includes(i), no = i === bad, x = p[0] - all / 2 + .2 + (i + .5) * w; v = no ? '0' : on ? '1' : v; paint.put(x, p[1] + .1, p[2] + .4, w - .04, on ? .22 : .08, .6, no ? BAD : on ? FILTER : mix(PLATE, FILTER, v === '1' ? .4 : .12), on ? PAPER : mix(BG, FILTER, .6)); paint.text(v, x, p[1] + (on ? .33 : .19), p[2] + .6, .36, on ? BG : MUTE, 1, .5); if (no) tag([x, p[1] + .5, p[2] + .3], says || '0: not in this file', 'info'); });
  }
  function sheet(p, title, rows, shown, e, w) { // records, readable
    const pitch = .5, d = pitch * rows.length + .75; paint.put(p[0], p[1], p[2] + d / 2 - .5, w * e, .1, d, PLATE, mix(LINE, PAPER, .4)); part('sheet', 'none', undefined, undefined, p[0], p[1], p[2] + d / 2 - .5, w, .12, d); if (e < .9) return;
    paint.text(title, p[0] - w / 2 + .2, p[1] + .11, p[2] - .02, .36, MUTE, .9);
    rows.forEach((r, i) => { const z = p[2] + .3 + i * pitch; if (!shown[i]) return; const hot = shown[i] === 2; paint.put(p[0], p[1] + .1, z, w - .3, .08, .44, hot ? COLOR[1] : mix(PLATE, COLOR[1], .3), hot ? PAPER : mix(BG, COLOR[1], .6)); const n = r.length, xs = n === 3 ? [0, .24, .62] : [0, .45]; r.forEach((v, j) => paint.text(v, p[0] - w / 2 + .3 + xs[j] * (w - .3), p[1] + .19, z + .18, .36, hot ? BG : j ? MUTE : PAPER, .95)); });
  }

  // ---- live: the same picture from the simulation ----
  let sim = null, now = 0, moves = [], lost = []; const heads = [0, 0, 0], leads = [0, 1, 2].map(() => [0, 0, 0]), heights = [0, 1, 2].map(() => new Float32Array(72));
  function begin() {
    if (sim) return; const { Cluster } = root.ZetaSim; sim = new Cluster(2026); sim.load({ put: 4, txn: .4 }); sim.advance(260); while (sim.sites[1].l0.length < 2) sim.advance(.5); // it has been running for a while
    sim.load({ put: .5, get: .3, scan: .12, txn: .1 }); sim.advance(12); now = sim.now; sim.sites.forEach((S, s) => { heads[s] = S.lsn; S.groups.forEach((r, g) => leads[s][g] = r.role === 'leader' ? 1 : 0); });
    sim.listener = (type, d) => {
      now = sim.now; const hop = (s, g, a, b) => moves.push({ t0: now, t1: now + .4, s, g, a, b });
      if (type === 'arrive' && (d.kind !== 'append' || d.size) && d.kind !== 'ack') hop(d.to, d.g, d.from < 0 ? client(d.to, (-1 - d.from) % 3) : link(d.to, d.from), d.kind === 'get' || d.kind === 'scan' ? [siteX(d.to) + treeX(d.g, 1), AT.mem.y + .4, AT.mem.z] : thread(d.to, d.g));
      else if (type === 'log' && d.rec.type !== 'outcome') hop(d.site, d.rec.g, thread(d.site, d.rec.g), writer(d.site));
      else if (type === 'run') hop(d.site, d.g, thread(d.site, d.g), [siteX(d.site) + treeX(d.g, d.tree), AT.mem.y + .2, rowZ(d.cell)]);
      else if (type === 'lost') { if (lost.length < 40) lost.push({ t: now, p: ends(d)[1].map((v, i) => i === 1 ? v + .45 : v) }); }
      else if (type === 'crash' || type === 'restart') label();
    };
  }
  const word = rec => rec.type === 'begin' ? 'leads' : rec.type === 'outcome' ? 'done' : rec.op ? key(rec.g, Math.floor((rec.op.g === rec.g ? rec.op.key : rec.op.key2) * PEOPLE.length)) : '';
  function model(S, s, dt) {
    const q = jump ? 1 : 1 - Math.exp(-dt * 9); heads[s] += (S.lsn - heads[s]) * q; if (Math.abs(S.lsn - heads[s]) > 12) heads[s] = S.lsn; S.groups.forEach((r, g) => leads[s][g] += ((S.up && r.role === 'leader' ? 1 : 0) - leads[s][g]) * q);
    const rows = (trees, own) => trees.map((c, i) => { const l = []; for (let n = 0; n < c.length; n++) { const j = i * 6 + n, want = c[n] ? Math.min(1.1, .1 + .08 * c[n]) : 0; if (own) heights[s][j] += (want - heights[s][j]) * q; const h = own ? heights[s][j] : want; if (h > .02) l.push({ row: n, h }); } return l; });
    const f = S.frozen.find(x => x.start), m = S.merge;
    return {
      s, up: S.up, lead: leads[s], vote: S.groups.map(r => r.role === 'candidate' ? 1 : 0), queue: S.groups.map(r => r.batch.length), busy: S.groups.map(r => r.batching ? 1 : 0), writer: S.sync ? 1 : 0, storage: [f ? 1 : 0, m ? 1 : 0, 0], tasks: [0, 0, 0],
      mem: rows(S.mem, true), fall: f ? { mem: rows(f.trees), e: clamp((now - f.start) / (f.end - f.start)), slot: f.slot } : null, head: heads[s], log: S.wal.slice(-14).map(r => ({ g: r.g, n: r.index, op: word(r), synced: r.synced ? 1 : 0, kept: r.lsn > S.released, minor: r.type === 'begin' || r.type === 'outcome', p: 1, lsn: r.lsn })),
      l0: S.l0, l1: S.l1, l2: S.l2, blobs: S.blobs.map(b => ({ size: b.size, p: clamp((now - b.t) / .7) })), merge: m ? Object.assign({}, m, { e: clamp((now - m.t0) / (m.t1 - m.t0)) }) : null
    };
  }
  const seenAs = (m, p, life) => part('msg' + m.id + m.kind + m.to, 'message', undefined, undefined, p[0], p[1] - .3, p[2], .6, .6, .6, { g: m.g, kind: life ? undefined : m.kind, text: life, far: m.from < 0 || m.to < 0 ? 'app' : 'peer', back: m.to < 0, what: life ? 'still here' : m.op && m.from < 0 ? NAMES[m.g] + '/' + key(m.g, Math.floor(m.op.key * PEOPLE.length)) : m.kind });
  const ends = m => [m.from < 0 ? pod(-1 - m.from) : m.to < 0 ? client(m.from, (-1 - m.to) % 3) : link(m.from, m.to), m.to < 0 ? pod(-1 - m.to) : m.from < 0 ? client(m.to, (-1 - m.from) % 3) : link(m.to, m.from)];
  function running() {
    lost = lost.filter(x => now - x.t < .9); for (const x of lost) cross(x.p, (1 - (now - x.t) / .9) * .6, .14);
    for (const m of sim.msgs) {
      const q = clamp((now - m.t0) / (m.t1 - m.t0)), vote = m.kind === 'vote' || m.kind === 'voted' || m.kind === 'handover', back = m.to < 0 || m.kind === 'ack' || m.kind === 'answer' || m.kind === 'pointed', c = vote ? VOTE : COLOR[m.g];
      const [a, b] = ends(m), f = route(a, b);
      if (m.kind === 'append' && !m.size || m.kind === 'ack' && !m.op || m.kind === 'voted' && !m.data.yes) { const p = f(q); paint.put(p[0], p[1] - .05, p[2], .1, .1, .1, mix(BG, c, .6), mix(BG, c, .6)); seenAs(m, p, m.kind === 'append' ? 'A sign of life' : undefined); continue; }
      const e = path(f, q, c, false, back); seenAs(m, e); if (m.kind === 'vote' || m.kind === 'handover') tag(e, m.kind === 'vote' ? 'vote for me?' : 'lead again', 'msg', c);
    }
    moves = moves.filter(m => m.t1 > now && sim.sites[m.s].up); for (const m of moves) { const p = route(m.a, m.b, .3)(ease((now - m.t0) / (m.t1 - m.t0))); paint.put(p[0], p[1] - .1, p[2], .22, .2, .22, COLOR[m.g], PAPER); }
    for (const S of sim.sites) for (const r of S.reads) { // a read stops where it finds the key; a scan goes through all layers at once
      const s = S.i, x = siteX(s), q = clamp((now - r.t0) / (r.t1 - r.t0)), stops = ['mem', 'l0', 'l1', 'l2'], zs = { mem: AT.mem.z - .3, l0: AT.l0.z - .5, l1: fileZ('l1'), l2: fileZ('l2') }, u = (r.g + (r.kind === 'get' ? r.key : q)) / 3, X = x + keyX(u);
      if (r.kind === 'get') { const f = q * (r.found + 1); for (let i = 0; i <= Math.min(r.found, Math.floor(f)); i++) { paint.put(X, AT[stops[i]].y + .05, zs[stops[i]], .24, .55, i < 2 ? 1.4 : .9, i === r.found ? OK : PAPER, i === r.found ? OK : PAPER, .3); if (i) paint.line([X, AT[stops[i - 1]].y, zs[stops[i - 1]]], [X, AT[stops[i]].y + .5, zs[stops[i]]], PAPER, .7, 1.2); } }
      else for (const l of stops) { const x0 = x + keyX(r.g / 3); paint.put((x0 + X) / 2, AT[l].y + .02, zs[l], Math.max(.02, X - x0), .5, l === 'mem' ? 1.8 : l === 'l0' ? 1.4 : .9, COLOR[r.g], COLOR[r.g], .13); paint.put(X, AT[l].y + .02, zs[l], .05, .6, l === 'mem' ? 1.8 : l === 'l0' ? 1.4 : .9, PAPER, PAPER, .5); }
    }
  }

  // ---- one picture ----
  let view3 = null, moving = false, spread = 0;
  function frame(dt) {
    tags = []; parts = []; paint.begin(); if (opened !== spread) open(spread); paint.scale = H * paint.ratio / Math.max(cam.h, cam.w * H / W);
    let shot; if (view === 'live') { drawn = sim.sites.map((S, s) => model(S, s, dt)); running(); shot = { W: drawn, on: null, sites: 'ABC', cam: LIVE.cam, e: 1 }; } else shot = telling();
    if (focus) shot = { W: shot.W, on: focus.on || shot.on, sites: focus.s === undefined ? shot.sites : SITE[focus.s], cam: focus.cam, e: focus.e === undefined ? shot.e : focus.e };
    const aspect = W / H, tall = aspect < 1.05, wide = shot.cam.w > 30, q = jump || still ? 1 : 1 - Math.exp(-dt * 3.4), near = jump || still ? 1 : 1 - Math.exp(-dt * 6); let off = 0;
    const to = (v, x, r) => { off += Math.abs(x - v); return v + (x - v) * r; };
    for (let s = 0; s < 3; s++) { here[s] = to(here[s], shot.sites.includes(SITE[s]) ? 1 : 0, near); LAYERS.forEach((l, i) => { power[s][i] = to(power[s][i], !shot.on || shot.on.includes(SITE[s] + '.' + l.k) || shot.on.includes(SITE[s]) ? 1 : 0, near); }); }
    spread = to(spread, shot.e, q); if (Math.abs(spread - shot.e) < .002) spread = shot.e;
    appPower = to(appPower, !shot.on || shot.on.includes('app') ? 1 : 0, near);
    const c3 = shot.cam, aim = { w: c3.w, h: c3.h, yaw: (tall && wide ? -.98 : -.22) + turn.yaw, pitch: (c3.pitch || .57) + turn.pitch }; if (tall) { if (wide) { aim.w = view === 'live' || shot.e ? 29 : 31; aim.h = 24; } else { aim.w *= .88; aim.h *= .88; aim.yaw += .1; } } const room = W > 900 ? wide ? 90 : 330 : 0; if (room) aim.w *= W / (W - room); aim.w /= turn.zoom; aim.h /= turn.zoom; aim.side = room / 2 / W; // beside the words
    for (const n of ['w', 'h', 'yaw', 'pitch', 'side']) cam[n] = to(cam[n], aim[n], q); for (let i = 0; i < 3; i++) cam.at[i] = to(cam.at[i], c3.at[i], q); moving = off > .02; jump = false;
    if (appPower > .02) { paint.put(0, APP.y - .14, APP.z + .1, 8, .14, 2.1, dim(PLATE, appPower), dim(LINE, appPower)); paint.text('YOUR APPLICATION', 0, APP.y + .01, APP.z + 1.09, .44, PAPER, .85 * appPower, .5); for (let i = 0; i < 5; i++) { const p = pod(i); paint.put(p[0], APP.y, p[2], .95, .3, .85, dim(mix(PLATE, PAPER, .1), appPower), dim(mix(LINE, PAPER, .3), appPower), 1, 1); } part('app', 'app', undefined, undefined, 0, APP.y - .14, APP.z + .1, 8, .44, 2.1); }
    cables(); for (let s = 0; s < 3; s++) if (here[s] > .5) site(shot.W[s]);
    if (focus && focus.open) { // what is in the part that was clicked
      focus.age = still ? 1 : Math.min(1, focus.age + dt * 2.4); if (focus.age < 1) moving = true; const e = ease(focus.age), p = focus.p, f = focus.from; for (const q of [-1, 1]) paint.line(f, [p[0] + q * 2.2 * e, p[1] + .1, p[2] - .55], PAPER, .5 * e, 1, .2); focus.open({ strip, bits, sheet }, p, e);
    }
    if (hover) hover = parts.find(q => q.id === hover.id) || null; if (hover && hover.kind !== 'layer') { const q = hover, m = q.kind === 'message' ? .1 : .05; paint.put(q.x, q.y - .02, q.z, q.w + m, q.h + .06, q.d + m, PAPER, PAPER, .16); }
    const c = view3 = camera(cam, aspect); paint.draw(c.vp); if (mouse && !drag) point(pick(mouse)); overlay(c); if (view === 'live') count();
  }

  // ---- words and controls ----
  const steps = $('.steps'), say = $('.saying'), play = $('.play'), back = $('.back'), closer = $('.closer'), leave = $('.leave'), next = $('.next'), pace = $('.count');
  const hold = st => Math.max(1.4, st.p.split(' ').length / 3.6 + 1.2 - st.dur);                          // time to read on
  const buttons = [0, 1, 2].map(i => { const b = document.createElement('button'); b.type = 'button'; b.className = 'power'; b.onclick = () => { if (sim.sites[i].up) sim.crash(i); else sim.restart(i); resume = true; run(true); label(); }; over.appendChild(b); return b; });
  function label() { buttons.forEach((b, i) => { const up = !sim || sim.sites[i].up; b.textContent = up ? 'Take offline' : 'Bring back'; b.setAttribute('aria-label', (up ? 'Take site ' : 'Bring back site ') + SITE[i] + (up ? ' offline' : '')); b.classList.toggle('off', !up); }); }
  let counted = ''; function count() { const s = `${sim.stats.writes.toLocaleString('en')} writes confirmed, ${sim.missing()} lost`; if (s !== counted) pace.textContent = counted = s; }
  function choose(v) {
    view = v; story = STORIES[v] || null; focus = null; trail = []; for (const b of $$('.tabs button')) b.setAttribute('aria-pressed', b.dataset.v === v); turn.yaw = turn.pitch = 0; turn.zoom = 1; point(null); const live = v === 'live'; if (live) begin();
    steps.innerHTML = ''; steps.hidden = live; $('.depth').hidden = live; $('.legend').hidden = pace.hidden = !live; back.hidden = next.hidden = live;
    if (story) fill();
    if (live) { caption(); run(!still); } else { go(0); if (!still) run(true); }
  }
  function fill() { // the steps at this level
    list = level === 1 ? story.brief.map(st => ({ st, of: st.of, kind: 'brief' })) : story.steps.flatMap((st, of) => [{ st, of, kind: 'step' }].concat(level === 3 ? st.deeper.map(d => ({ st: d, of, kind: 'deep' })) : []));
    steps.innerHTML = ''; list.forEach(({ st, kind }, i) => { const li = document.createElement('li'), b = document.createElement('button'), p = document.createElement('p'); b.type = 'button'; b.textContent = st.t; p.textContent = st.p; b.onclick = () => go(i); if (kind === 'deep') li.dataset.deep = ''; li.append(b, p); steps.appendChild(li); });
    for (const b of $$('.depth button')) b.setAttribute('aria-pressed', +b.dataset.l === level);
  }
  function dive(l) { // to another level, at the same moment of the story
    if (l === level || !story) return; const was = list[k], deep = l === 3 && was.kind === 'step' && was.st.deeper.length; level = l; fill(); let i = 0; list.forEach((x, j) => { if (x.of <= was.of && x.kind !== 'deep') i = j; }); go(i + (deep ? 1 : 0));
  }
  function caption() { // the words of the step, or of the part that one looks at
    leave.hidden = !focus; if (focus) { closer.hidden = true; return tell(focus.t, focus.text, focus.where); } if (view === 'live') { closer.hidden = true; return tell(LIVE.t, LIVE.p, ''); }
    const { st } = list[k]; tell(st.t, st.p, `${k + 1} / ${list.length}`); closer.hidden = level === 3 || level === 2 && !st.deeper.length; closer.textContent = level === 1 ? 'Look inside' : 'Under the hood';
  }
  // ---- looking at one part ----
  const BRIEF_ONES = ['message', 'card', 'row', 'block', 'index', 'filter', 'file']; // in "Live" these would not wait
  function look(q) {
    const a = about(q); if (!a || q.kind === 'field' || focus && focus.id === q.id) return; if (!focus) resume = playing; else trail.push(focus); if (view !== 'live' || BRIEF_ONES.includes(q.kind)) run(false);
    const l = AT[q.k], x = q.s === undefined ? q.x : siteX(q.s), dy = l ? l.open[0] - l.y : 0, dz = l ? l.open[1] - l.z : 0, y = q.y + dy, z = q.z + dz, f = { id: q.id, kind: q.kind, s: q.s, t: a.t, text: a.p, where: a.where, age: 0, e: q.s === undefined ? undefined : 1, on: q.s === undefined ? q.kind === 'app' ? ['app'] : null : [SITE[q.s] + (q.kind === 'site' ? '' : '.' + q.k)], open: a.open || null, from: [q.x, y + q.h, z] };
    if (q.kind === 'site') f.cam = { at: [x - 1.4, 5.1, .4], w: 14.5, h: 16 }; else if (q.kind === 'app') f.cam = { at: [0, APP.y, APP.z], w: 10.5, h: 6 }; else if (q.kind === 'layer') f.cam = { at: [x + l.open[3], l.open[0], l.open[1]], w: l.open[4] + 2.3, h: l.open[3] ? 5.2 : 5.6, pitch: .78 }; else if (q.kind === 'copy') { f.cam = { at: [q.x * .6 + x * .4, l.open[0], l.open[1]], w: 8, h: 5, pitch: .78 }; f.open = null; }
    else if (f.open) { const X = x - (l && l.open[3] ? 3.4 : 0), Y = l ? l.open[0] : y, Z = l ? l.open[1] : z; f.p = l ? [X, Y + 1.2, Z + 1.5] : [x, y - .4, z + 1.7]; f.cam = { at: [X, Y + .7 - (l ? 0 : .9), Z + 1], w: 11, h: 6.6, pitch: .8 }; }
    else { const w = clamp(Math.max(q.w, q.d) * 3.4, 3.6, 9); f.cam = { at: [q.x, y, z], w, h: w * .6, pitch: .82 }; }
    focus = f; turn.zoom = 1; point(null); caption(); nudge();
  }
  function unlook(all) { // back to what one saw before
    if (!focus) return; const had = document.activeElement === leave; focus = all ? null : trail.pop() || null; if (!focus) { trail = []; if (resume) run(true); else if (view !== 'live' && !still && t < list[k].st.dur) { once = true; last = performance.now(); } } caption(); if (had && leave.hidden) play.focus({ preventScroll: true }); nudge();
  }
  leave.onclick = () => unlook(); addEventListener('keydown', e => { if (e.key === 'Escape' && focus && seen) unlook(); });
  function tell(title, text, n) { say.querySelector('small').textContent = n; say.querySelector('b').textContent = title; say.querySelector('p').textContent = text; }
  function go(i) { // to a step; when paused it plays once, and without motion it is shown as it ends
    clearTimeout(waiting); const had = document.activeElement; once = !playing && !still; k = i; const { st } = list[k]; t = still && !playing ? st.dur : 0; focus = null; trail = []; caption(); back.disabled = k === 0; next.disabled = k === list.length - 1;
    [...steps.children].forEach((li, j) => { li.className = j === k ? 'on' : j < k ? 'past' : ''; if (j === k) li.setAttribute('aria-current', 'step'); else li.removeAttribute('aria-current'); }); const li = steps.children[k]; const x = li.offsetLeft - steps.offsetLeft; if (x < steps.scrollLeft + 30 || x + li.offsetWidth > steps.scrollLeft + steps.clientWidth - 30) steps.scrollLeft = x - 60; if (had === closer && closer.hidden || had === back && back.disabled || had === next && next.disabled) li.firstChild.focus({ preventScroll: true }); ask();
  }
  function run(on) { playing = on; once = false; play.setAttribute('aria-label', on ? 'Pause' : 'Play'); play.classList.toggle('on', on); last = performance.now(); ask(); }
  play.onclick = () => { if (focus && !playing) { focus = null; trail = []; caption(); } if (!playing && story && k === list.length - 1 && t >= list[k].st.dur) { run(true); go(0); } else { if (playing) resume = false; run(!playing); } };
  back.onclick = () => go(Math.max(0, k - 1)); next.onclick = () => go(Math.min(list.length - 1, k + 1));
  closer.onclick = () => dive(level + 1); for (const b of $$('.depth button')) b.onclick = () => dive(+b.dataset.l);
  for (const b of $$('.pace button')) b.onclick = () => { speed = +b.dataset.x; for (const o of $$('.pace button')) o.setAttribute('aria-pressed', o === b); };
  for (const b of $$('.tabs button')) b.onclick = () => choose(b.dataset.v);

  // ---- time ----
  let asked = 0, waiting = 0, once = false, slow = 0, scale = 1, until = 0; const ask = () => { if (paint && !asked) asked = requestAnimationFrame(tick); }, nudge = () => { until = Date.now() + 600; ask(); }; // redraws for a moment, also while paused
  function size() { const w = canvas.clientWidth, h = canvas.clientHeight; paint.ratio = Math.max(1, Math.min(2, devicePixelRatio || 1) * scale); const a = Math.round(w * paint.ratio), b = Math.round(h * paint.ratio); if (canvas.width !== a || canvas.height !== b) { canvas.width = a; canvas.height = b; } W = w; H = h; }
  function tick(at) {
    asked = 0; clearTimeout(waiting); const real = (at - last) / 1000, dt = Math.min(.05, Math.max(0, real)); last = at; if (!W) return;
    if (once && seen) { const end = list[k].st.dur; t = Math.min(end, t + dt * speed * PACE); once = t < end; }
    if (playing && seen) {
      if (view === 'live') { sim.advance(dt * speed * PACE); now = sim.now; }
      else { const { st } = list[k]; t += dt * speed * PACE; if (t > st.dur + hold(st)) { if (k < list.length - 1) go(k + 1); else run(false); } }
      slow = slow * .95 + (real < .5 ? real : 0) * .05; if (slow > .045 && scale > .55) { scale *= .8; slow = .016; size(); } // a slow machine gets fewer pixels
    }
    frame(dt || .016); if (seen && (playing && (view === 'live' || t < list[k].st.dur) || once || moving || Date.now() < until)) ask(); else if (seen && playing) wake();
  }
  function wake() { clearTimeout(waiting); const from = performance.now(); waiting = setTimeout(() => { if (playing && seen && view !== 'live') { t += (performance.now() - from) / 1000 * speed * PACE; last = performance.now(); ask(); } }, 200); } // nothing moves while one reads

  // ---- pointer: drag to turn, point at a layer to have it explained ----
  let drag = null, touch = false; const spot = e => { const b = canvas.getBoundingClientRect(); return { x: e.clientX - b.left, y: e.clientY - b.top }; };
  stage.addEventListener('pointerdown', e => { if (e.button || e.ctrlKey || drag || e.target.closest('button, .saying')) return; drag = { x: e.clientX, y: e.clientY, yaw: turn.yaw, pitch: turn.pitch, id: e.pointerId, moved: false }; });
  addEventListener('pointermove', e => { if (!drag || e.pointerId !== drag.id) return; if (e.pointerType === 'mouse' && !(e.buttons & 1)) { drag = null; stage.classList.remove('drag'); return; } const dx = e.clientX - drag.x, dy = e.clientY - drag.y; if (!drag.moved && Math.hypot(dx, dy) < 5) return; if (!drag.moved) { drag.moved = true; stage.classList.add('drag'); point(null); } turn.yaw = clamp(drag.yaw - dx * .006, -.9, 1.3); if (e.pointerType === 'mouse') turn.pitch = clamp(drag.pitch + dy * .004, -.38, .6); nudge(); });
  const drop = e => { if (!drag || e.pointerId !== drag.id) return; if (!drag.moved && e.type === 'pointerup') { const q = pick(spot(e)), again = q && hover && hover.id === q.id; touch = e.pointerType !== 'mouse'; if (!q) { if (touch && hover) point(null); else unlook(); } else if (touch && !again) point(q); else look(q); } drag = null; stage.classList.remove('drag'); };
  addEventListener('pointerup', drop); addEventListener('pointercancel', drop);
  stage.addEventListener('pointermove', e => { if (e.pointerType !== 'mouse') return; touch = false; mouse = e.target.closest('button, .saying') ? null : spot(e); if (!drag) point(mouse && pick(mouse)); });
  stage.addEventListener('pointerleave', e => { if (e.pointerType === 'mouse') { mouse = null; point(null); } });
  for (const b of $$('.zoom button')) b.onclick = () => { if (focus && (b.dataset.z === '0' || b.dataset.z === '-1' && turn.zoom <= 1)) { unlook(b.dataset.z === '0'); if (b.dataset.z !== '0') return; } turn.zoom = b.dataset.z === '0' ? 1 : clamp(turn.zoom * (b.dataset.z === '1' ? 1.25 : .8), .6, 3); if (b.dataset.z === '0') turn.yaw = turn.pitch = 0; nudge(); };
  function pick(m) { // the part under a place in the picture; what is too small to see stands for what it belongs to
    if (!view3) return null; const nx = m.x / W * 2 - 1, ny = 1 - m.y / H * 2, c = view3, d = [0, 1, 2].map(i => c.f[i] + c.r[i] * nx * c.tan * c.aspect + c.u[i] * ny * c.tan), e = c.eye; let best = null, near = 1e9;
    for (const q of parts) {
      let t0 = 0, t1 = 1e9; const cut = (o, v, lo, hi) => { let a = (lo - o) / v, z = (hi - o) / v; if (a > z) [a, z] = [z, a]; if (a > t0) t0 = a; if (z < t1) t1 = z; };
      cut(e[0], d[0], q.x - q.w / 2, q.x + q.w / 2); cut(e[1], d[1], q.y, q.y + q.h); cut(e[2], d[2], q.z - q.d / 2, q.z + q.d / 2); if (t0 < t1 && t0 < near) { near = t0; best = q; }
    }
    const unit = H / Math.max(cam.h, cam.w * H / W); while (best && best.up && Math.min(best.w, best.d * .6 + best.h * .8) * unit < 8) best = best.up;
    return best && best.kind !== 'none' && !(focus && best.kind === 'site') ? best : null; // from close by, the ground is only what lies around
  }
  function point(q) { if (q && focus && focus.id === q.id) q = null; if (q && hover && q.id === hover.id || !q && !hover) return; hover = q; nudge(); }

  // The same explanations as a list, for those who cannot point.
  const names = $('.layers dl'); for (const l of LAYERS) { const d = document.createElement('div'), a = document.createElement('dt'), b = document.createElement('dd'); a.textContent = l.tip[0]; b.textContent = l.tip[1]; d.append(a, b); names.appendChild(d); }
  if (paint) {
    canvas.addEventListener('webglcontextlost', e => e.preventDefault()); canvas.addEventListener('webglcontextrestored', () => { paint.init(); ask(); });
    if (document.fonts) document.fonts.load('500 64px "JetBrains Mono"').then(() => { paint.letters(); ask(); }, () => {});
    new ResizeObserver(() => { size(); nudge(); }).observe(canvas); size();
    new IntersectionObserver(es => { seen = es[es.length - 1].isIntersecting; last = performance.now(); if (seen) ask(); }, { threshold: .25 }).observe(stage);
    document.addEventListener('visibilitychange', () => { last = performance.now(); ask(); });
  }
  label(); choose('write');
  return { choose, go, run, cam, turn, at(v, l, i, u) { if (v !== view) choose(v); run(false); if (story) { dive(l); go(i); once = false; t = list[i].st.dur * (u === undefined ? 1 : u); } jump = true; ask(); }, get sim() { return sim; } }; // for trying things out from the console
};
})(self);
