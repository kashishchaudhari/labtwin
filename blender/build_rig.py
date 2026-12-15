"""
Builds the flow-chemistry rig (3x VICI M6 pumps -> cross mixer -> heated PFA coil
-> back-pressure regulator -> inline FTIR flow cell -> GC sampler) in Blender and
exports it as a GLB for the web twin.

Geometry comes from src/rig_layout.json, the same file the web app uses to animate
flow, so the 3D model and the simulation never drift apart. Change the layout
there and re-run this script.

Run:
    blender --background --python blender/build_rig.py -- public/rig.glb
or, with the bpy wheel (pip install bpy):
    python blender/build_rig.py public/rig.glb
"""
import json
import math
import os
import sys

import bpy

HERE = os.path.dirname(os.path.abspath(__file__))
LAYOUT = json.load(open(os.path.join(HERE, "..", "src", "rig_layout.json")))

argv = sys.argv
out = argv[argv.index("--") + 1] if "--" in argv else (argv[1] if len(argv) > 1 and argv[1].endswith(".glb") else "public/rig.glb")
OUT = os.path.abspath(out)

bpy.ops.wm.read_factory_settings(use_empty=True)


# ---------- materials ----------
def mat(name, color, metallic=0.0, rough=0.5, alpha=1.0, emit=None):
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    b = m.node_tree.nodes.get("Principled BSDF")
    b.inputs["Base Color"].default_value = (*color, 1)
    b.inputs["Metallic"].default_value = metallic
    b.inputs["Roughness"].default_value = rough
    if alpha < 1:
        b.inputs["Alpha"].default_value = alpha
        for attr, val in (("surface_render_method", "BLENDED"), ("blend_method", "BLEND")):
            try:
                setattr(m, attr, val)
            except Exception:
                pass
    if emit:
        b.inputs["Emission Color"].default_value = (*emit, 1)
        b.inputs["Emission Strength"].default_value = 2.0
    return m


M = {
    "bench": mat("Bench", (0.16, 0.17, 0.19), rough=0.8),
    "body": mat("InstrumentBody", (0.86, 0.87, 0.88), rough=0.45),
    "dark": mat("DarkPanel", (0.08, 0.09, 0.1), rough=0.4),
    "steel": mat("Steel", (0.7, 0.72, 0.75), metallic=1.0, rough=0.25),
    "glass": mat("Glass", (0.85, 0.92, 1.0), rough=0.05, alpha=0.25),
    "tube": mat("PFA_Tube", (0.92, 0.95, 0.98), rough=0.2, alpha=0.55),
    "heater": mat("HeaterBlock", (0.55, 0.2, 0.12), metallic=0.6, rough=0.35),
    "jacket": mat("ReactorJacket", (1.0, 0.55, 0.3), rough=0.1, alpha=0.18),
    "screen": mat("Screen", (0.02, 0.05, 0.08), emit=(0.1, 0.55, 0.9)),
    "accent": mat("Accent", (0.15, 0.45, 0.85), rough=0.4),
    "vial": mat("Vial", (0.9, 0.95, 1.0), rough=0.05, alpha=0.35),
}


def box(name, loc, size, m, bevel=0.01):
    bpy.ops.mesh.primitive_cube_add(location=loc)
    o = bpy.context.active_object
    o.name = name
    o.scale = (size[0] / 2, size[1] / 2, size[2] / 2)
    bpy.ops.object.transform_apply(scale=True)
    if bevel:
        mod = o.modifiers.new("bevel", "BEVEL")
        mod.width = bevel
        mod.segments = 3
    o.data.materials.append(m)
    return o


def cyl(name, loc, r, h, m, rot=(0, 0, 0), verts=48):
    bpy.ops.mesh.primitive_cylinder_add(radius=r, depth=h, location=loc, rotation=rot, vertices=verts)
    o = bpy.context.active_object
    o.name = name
    o.data.materials.append(m)
    bpy.ops.object.shade_smooth()
    return o


def tube(name, pts, m, r=0.007):
    cu = bpy.data.curves.new(name, "CURVE")
    cu.dimensions = "3D"
    cu.bevel_depth = r
    cu.bevel_resolution = 4
    sp = cu.splines.new("POLY")
    sp.points.add(len(pts) - 1)
    for i, p in enumerate(pts):
        sp.points[i].co = (*p, 1)
    o = bpy.data.objects.new(name, cu)
    bpy.context.collection.objects.link(o)
    o.data.materials.append(m)
    return o


# ---------- bench ----------
b = LAYOUT["bench"]
box("Bench", (0, 0, -b["size"][2] / 2), b["size"], M["bench"], bevel=0.02)

# ---------- reservoirs ----------
for k, r in LAYOUT["reservoirs"].items():
    x, y, z = r["pos"]
    cyl(f"Reservoir_{k}", (x, y, z + 0.14), 0.085, 0.28, M["glass"])
    cyl(f"Reservoir_{k}_Liquid", (x, y, z + 0.1), 0.078, 0.19, mat(f"Liquid_{k}", tuple(r["color"]), rough=0.1, alpha=0.75))
    cyl(f"Reservoir_{k}_Cap", (x, y, z + 0.30), 0.04, 0.04, M["accent"])

# ---------- M6 pumps ----------
for k, p in LAYOUT["pumps"].items():
    x, y, z = p["pos"]
    box(f"Pump_{k}", (x, y, z + 0.09), (0.26, 0.2, 0.18), M["body"])
    box(f"Pump_{k}_Display", (x + 0.131, y - 0.04, z + 0.12), (0.004, 0.08, 0.05), M["screen"], bevel=0)
    cyl(f"Pump_{k}_Head", (x + 0.15, y + 0.05, z + 0.09), 0.035, 0.05, M["steel"], rot=(0, math.pi / 2, 0))

# ---------- cross mixer ----------
x, y, z = LAYOUT["mixer"]["pos"]
box("Mixer", (x, y, z), (0.05, 0.05, 0.05), M["steel"], bevel=0.006)

# ---------- heated coil reactor ----------
rc = LAYOUT["reactor"]
cx, cy, _ = rc["center"]
box("Reactor_Block", (cx, cy, 0.03), (0.46, 0.46, 0.06), M["heater"])
cyl("Reactor_Jacket", (cx, cy, (rc["z0"] + rc["z1"]) / 2 + 0.01), rc["radius"] + 0.04, rc["z1"] - rc["z0"] + 0.08, M["jacket"], verts=64)
cyl("Reactor_Mandrel", (cx, cy, (rc["z0"] + rc["z1"]) / 2), rc["radius"] - 0.02, rc["z1"] - rc["z0"] + 0.02, M["steel"])
n = rc["turns"] * 48
helix = [
    (cx + rc["radius"] * math.cos(2 * math.pi * rc["turns"] * i / n), cy + rc["radius"] * math.sin(2 * math.pi * rc["turns"] * i / n), rc["z0"] + (rc["z1"] - rc["z0"]) * i / n)
    for i in range(n + 1)
]
tube("Reactor_Coil", helix, M["tube"], r=0.008)

# ---------- BPR ----------
x, y, z = LAYOUT["bpr"]["pos"]
cyl("BPR", (x, y, z), 0.03, 0.09, M["steel"], rot=(0, math.pi / 2, 0), verts=6)

# ---------- inline FTIR ----------
x, y, z = LAYOUT["ir"]["pos"]
box("FTIR", (x + 0.02, y + 0.17, z + 0.12), (0.36, 0.26, 0.24), M["body"])
box("FTIR_Screen", (x + 0.02, y + 0.039, z + 0.16), (0.2, 0.004, 0.1), M["screen"], bevel=0)
box("IR_Cell", (x, y, z + 0.08), (0.08, 0.06, 0.06), M["dark"], bevel=0.005)

# ---------- GC + sampler ----------
x, y, z = LAYOUT["gc"]["pos"]
box("GC", (x, y + 0.05, z + 0.25), (0.55, 0.45, 0.5), M["body"])
box("GC_Door", (x - 0.05, y - 0.176, z + 0.22), (0.32, 0.004, 0.3), M["dark"], bevel=0)
box("GC_Screen", (x + 0.19, y - 0.176, z + 0.38), (0.1, 0.004, 0.07), M["screen"], bevel=0)
cyl("GC_Injector", (x + 0.12, y + 0.05, z + 0.52), 0.03, 0.05, M["steel"])
x, y, z = LAYOUT["sampler"]["pos"]
box("Sampler_Rack", (x, y, z + 0.03), (0.26, 0.14, 0.06), M["accent"])
for i in range(5):
    cyl(f"Sampler_Vial_{i}", (x - 0.1 + i * 0.05, y, z + 0.1), 0.016, 0.08, M["vial"], verts=24)

# ---------- tubing ----------
for k, pts in LAYOUT["paths"].items():
    tube(f"Tube_{k}", pts, M["tube"])

# convert curves to meshes so they export cleanly
bpy.ops.object.select_all(action="DESELECT")
for o in bpy.data.objects:
    if o.type == "CURVE":
        o.select_set(True)
        bpy.context.view_layer.objects.active = o
bpy.ops.object.convert(target="MESH")

os.makedirs(os.path.dirname(OUT), exist_ok=True)
bpy.ops.export_scene.gltf(filepath=OUT, export_format="GLB", export_yup=True, export_apply=True)
print("wrote", OUT)
