Blender - preferences of Braas:
- Git repo:  `https://github.com/rddrdhd/braas-hpc.git`
- Branch:  `blender-5.3`
- Link (Blender): `https://download.blender.org/release/Blender5.3/blender-5.3.0-linux-x64.tar.xz `

Needed to install stuff locally instead of "Install dpenedencies":

    & "C:\Program Files\Blender Foundation\Blender 5.3\5.3\python\bin\python.exe" -m pip install --target "$env:APPDATA\Blender Foundation\Blender\5.3\scripts\modules" paramiko==4.0.0 scp==0.15.0 asyncssh==2.22.0

Update scenes from Dan:

    s = bpy.context.scene
    nt = s.compositing_node_group
    for name, layer in (("Render Layers", "ViewLayer"), ("Render Layers.001", "SegmentationLayer")):
        nt.nodes[name].scene = s
        nt.nodes[name].layer = layer

        