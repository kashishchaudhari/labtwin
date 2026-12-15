// three.js view of the Blender rig with animated flow.
import * as THREE from 'three';
import { GLTFLoader } from 'three/examples/jsm/loaders/GLTFLoader.js';
import { OrbitControls } from 'three/examples/jsm/controls/OrbitControls.js';
import { CSS2DRenderer, CSS2DObject } from 'three/examples/jsm/renderers/CSS2DRenderer.js';
import layout from './rig_layout.json';

// Blender (Z up) -> three (Y up)
const v3 = ([x, y, z]) => new THREE.Vector3(x, z, -y);

function helixPoints() {
  const rc = layout.reactor;
  const n = rc.turns * 48;
  const pts = [];
  for (let i = 0; i <= n; i++) {
    const a = (2 * Math.PI * rc.turns * i) / n;
    pts.push([rc.center[0] + rc.radius * Math.cos(a), rc.center[1] + rc.radius * Math.sin(a), rc.z0 + ((rc.z1 - rc.z0) * i) / n]);
  }
  return pts;
}

class Polyline {
  constructor(pts) {
    this.p = pts.map(v3);
    this.cum = [0];
    for (let i = 1; i < this.p.length; i++) this.cum.push(this.cum[i - 1] + this.p[i].distanceTo(this.p[i - 1]));
    this.len = this.cum.at(-1);
  }
  at(s, out) {
    s = ((s % this.len) + this.len) % this.len;
    let i = 1;
    while (i < this.cum.length - 1 && this.cum[i] < s) i++;
    const f = (s - this.cum[i - 1]) / (this.cum[i] - this.cum[i - 1] || 1);
    return out.copy(this.p[i - 1]).lerp(this.p[i], f);
  }
}

export class RigView {
  constructor(host) {
    this.host = host;
    const w = host.clientWidth, h = host.clientHeight;
    this.renderer = new THREE.WebGLRenderer({ antialias: true, alpha: true });
    this.renderer.setPixelRatio(Math.min(devicePixelRatio, 2));
    this.renderer.setSize(w, h);
    this.renderer.toneMapping = THREE.ACESFilmicToneMapping;
    host.appendChild(this.renderer.domElement);
    this.labels = new CSS2DRenderer();
    this.labels.setSize(w, h);
    this.labels.domElement.className = 'labels';
    host.appendChild(this.labels.domElement);

    this.scene = new THREE.Scene();
    this.camera = new THREE.PerspectiveCamera(38, w / h, 0.05, 50);
    this.camera.position.set(0.2, 2.1, 3.1);
    this.controls = new OrbitControls(this.camera, this.labels.domElement);
    this.controls.target.set(0, 0.15, 0);
    this.controls.enableDamping = true;
    this.controls.maxPolarAngle = Math.PI * 0.48;

    this.scene.add(new THREE.HemisphereLight(0xdfe8ff, 0x20242a, 1.6));
    const key = new THREE.DirectionalLight(0xffffff, 2.2);
    key.position.set(2, 4, 3);
    this.scene.add(key);
    const rim = new THREE.DirectionalLight(0x88aaff, 0.8);
    rim.position.set(-3, 2, -3);
    this.scene.add(rim);

    this.flows = { A: 0, B: 0, C: 0 };
    this.T = 25;
    this.X = 0;
    this.running = false;
    this.buildParticles();
    this.buildLabels();
    const onRig = (g) => {
      this.rig = g.scene;
      this.scene.add(this.rig);
      this.jacket = this.rig.getObjectByName('Reactor_Jacket');
      if (this.jacket) this.jacket.material = this.jacket.material.clone();
      this.ready = true;
    };
    const loader = new GLTFLoader();
    if (window.__RIG_GLB_B64__) {
      // hosts that can't serve .glb files get the model embedded as base64
      const bin = Uint8Array.from(atob(window.__RIG_GLB_B64__), (c) => c.charCodeAt(0));
      loader.parse(bin.buffer, '', onRig, (e) => console.warn('embedded rig failed', e));
    } else {
      loader.load('rig.glb', onRig, undefined, (e) => console.warn('rig.glb failed to load', e));
    }

    new ResizeObserver(() => this.resize()).observe(host);
    this.clock = new THREE.Clock();
    this.renderer.setAnimationLoop(() => this.tick());
  }

  resize() {
    const w = this.host.clientWidth, h = this.host.clientHeight;
    this.camera.aspect = w / h;
    this.camera.updateProjectionMatrix();
    this.renderer.setSize(w, h);
    this.labels.setSize(w, h);
  }

  buildParticles() {
    const P = layout.paths;
    const down = [...P.toReactor, ...helixPoints(), ...P.fromReactor, ...P.toIR, ...P.toSampler];
    this.streams = {
      A: { line: new Polyline(P.A), color: new THREE.Color('#d9d4c4') },
      B: { line: new Polyline(P.B), color: new THREE.Color('#9cc4ec') },
      C: { line: new Polyline(P.C), color: new THREE.Color('#f2c45a') },
      M: { line: new Polyline(down), color: new THREE.Color('#338ced') },
    };
    const geo = new THREE.SphereGeometry(0.009, 10, 8);
    for (const [k, s] of Object.entries(this.streams)) {
      const n = k === 'M' ? 260 : 40;
      s.mesh = new THREE.InstancedMesh(geo, new THREE.MeshStandardMaterial({ color: s.color, emissive: s.color, emissiveIntensity: 0.6 }), n);
      s.offsets = Array.from({ length: n }, (_, i) => (i / n) * s.line.len);
      s.mesh.count = 0;
      this.scene.add(s.mesh);
    }
  }

  buildLabels() {
    const mk = (pos, cls) => {
      const d = document.createElement('div');
      d.className = `tag ${cls || ''}`;
      const o = new CSS2DObject(d);
      o.position.copy(v3(pos));
      this.scene.add(o);
      return d;
    };
    this.tags = {
      A: mk([-1.1, -0.5, 0.26]),
      B: mk([-1.1, 0.0, 0.26]),
      C: mk([-1.1, 0.5, 0.26]),
      R: mk([0, 0, 0.55], 'hot'),
      IR: mk([0.97, 0.17, 0.33]),
      GC: mk([1.6, 0.4, 0.62]),
    };
    this.setState({});
  }

  setState({ flows, T, X, etcl, running, gcX }) {
    if (flows) this.flows = { A: flows.qA, B: flows.qB, C: flows.qC };
    if (T !== undefined) this.T = T;
    if (X !== undefined) this.X = X;
    if (running !== undefined) this.running = running;
    if (gcX !== undefined) this.gcX = gcX;
    if (etcl !== undefined) this.etcl = etcl;
    if (flows && !flows.qA) { this.gcX = undefined; this.etcl = undefined; }
    gcX = this.gcX;
    etcl = this.etcl;
    const f = (v) => (v ?? 0).toFixed(3);
    this.tags.A.innerHTML = `<b>M6 A</b> AcOH<br>${f(this.flows.A)} mL/min`;
    this.tags.B.innerHTML = `<b>M6 B</b> EtOH<br>${f(this.flows.B)} mL/min`;
    this.tags.C.innerHTML = `<b>M6 C</b> HCl/EtOH<br>${f(this.flows.C)} mL/min`;
    this.tags.R.innerHTML = `<b>Coil reactor</b> 10 mL<br>${this.T.toFixed(0)} &deg;C`;
    this.tags.IR.innerHTML = `<b>Inline FTIR</b><br>${this.X ? `X = ${(this.X * 100).toFixed(1)}%` : 'idle'}`;
    this.tags.GC.innerHTML = `<b>GC-FID</b><br>${gcX !== undefined ? `X = ${(gcX * 100).toFixed(1)}%` : 'waiting'}${etcl !== undefined ? `<br>EtCl ${(etcl * 100).toFixed(2)}%` : ''}`;
  }

  tick() {
    const dt = Math.min(this.clock.getDelta(), 0.05);
    this.controls.update();
    const tmp = new THREE.Vector3();
    const mtx = new THREE.Matrix4();
    const total = this.flows.A + this.flows.B + this.flows.C;
    for (const [k, s] of Object.entries(this.streams)) {
      const q = k === 'M' ? total : this.flows[k];
      const on = this.running && q > 0;
      s.mesh.count = on ? s.offsets.length : 0;
      if (!on) continue;
      const speed = 0.08 + 0.12 * Math.min(q / 2, 2);
      for (let i = 0; i < s.offsets.length; i++) {
        s.offsets[i] += speed * dt;
        s.line.at(s.offsets[i], tmp);
        mtx.makeTranslation(tmp.x, tmp.y, tmp.z);
        s.mesh.setMatrixAt(i, mtx);
      }
      s.mesh.instanceMatrix.needsUpdate = true;
      if (k === 'M') {
        // product stream shifts blue -> aqua as conversion rises
        s.mesh.material.color.set('#338ced').lerp(new THREE.Color('#00a888'), Math.min(1, this.X / 0.8));
        s.mesh.material.emissive.copy(s.mesh.material.color);
      }
    }
    if (this.jacket) {
      const h = Math.max(0, Math.min(1, (this.T - 25) / 95));
      this.jacket.material.emissive = new THREE.Color('#ff5a1f');
      this.jacket.material.emissiveIntensity = this.running ? 0.15 + 1.4 * h : 0.05;
    }
    this.renderer.render(this.scene, this.camera);
    this.labels.render(this.scene, this.camera);
  }
}
