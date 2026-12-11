/**
 * Soft contact shadow (same technique as drei's <ContactShadows>: an
 * orthographic depth pass from below, blurred twice) with two additions for
 * mobile GPUs:
 *   - `every`: while the scene animates, re-render the shadow only every Nth
 *     frame (it is a soft, low-frequency signal — one frame of lag is invisible);
 *   - `refresh`: bump to force a re-render on the next frame (paused scrubs,
 *     camera-only frames never need a new shadow because the shadow does not
 *     depend on the camera).
 */
import { useEffect, useMemo, useRef } from 'react'
import * as THREE from 'three'
import { useFrame, useThree } from '@react-three/fiber'
import { HorizontalBlurShader, VerticalBlurShader } from 'three-stdlib'

export interface SoftShadowProps {
  position: [number, number, number]
  /** World size of the shadow square. */
  scale: number
  resolution?: number
  /** Height of the depth capture volume above the floor. */
  far?: number
  blur?: number
  opacity?: number
  color?: THREE.ColorRepresentation
  /** Render the depth pass every N frames while animating (1 = every frame). */
  every?: number
  /** Second, finer blur pass. */
  smooth?: boolean
  /** Changing this forces a re-render on the next frame. */
  refresh?: unknown
  /**
   * Whether geometry is moving. When false the depth pass only re-runs after
   * `refresh` changes (camera-only frames reuse the last shadow).
   */
  animating?: boolean
}

export function SoftShadow({
  position,
  scale,
  resolution = 512,
  far = 1.7,
  blur = 2.4,
  opacity = 0.5,
  color = '#000000',
  every = 1,
  smooth = true,
  refresh,
  animating = true,
}: SoftShadowProps) {
  const scene = useThree((s) => s.scene)
  const gl = useThree((s) => s.gl)
  const group = useRef<THREE.Group>(null)
  const res = useMemo(() => {
    const rt = new THREE.WebGLRenderTarget(resolution, resolution)
    const rtBlur = new THREE.WebGLRenderTarget(resolution, resolution)
    rt.texture.generateMipmaps = rtBlur.texture.generateMipmaps = false
    const plane = new THREE.PlaneGeometry(scale, scale).rotateX(Math.PI / 2)
    // full-screen quad for the separable blur
    const quadGeo = new THREE.PlaneGeometry(2, 2)
    const blurPlane = new THREE.Mesh(quadGeo)
    blurPlane.position.z = -0.5
    blurPlane.updateMatrixWorld()
    const quadCam = new THREE.OrthographicCamera(-1, 1, 1, -1, 0, 1)
    const depth = new THREE.MeshDepthMaterial()
    depth.depthTest = depth.depthWrite = false
    const col = new THREE.Color(color)
    depth.onBeforeCompile = (shader) => {
      shader.uniforms.ucolor = { value: col }
      shader.fragmentShader = shader.fragmentShader
        .replace('void main() {', 'uniform vec3 ucolor;\nvoid main() {')
        .replace('vec4( vec3( 1.0 - fragCoordZ ), opacity );', 'vec4( ucolor * fragCoordZ * 2.0, ( 1.0 - fragCoordZ ) * 1.0 );')
    }
    const hBlur = new THREE.ShaderMaterial(HorizontalBlurShader)
    const vBlur = new THREE.ShaderMaterial(VerticalBlurShader)
    hBlur.depthTest = vBlur.depthTest = false
    const cam = new THREE.OrthographicCamera(-scale / 2, scale / 2, scale / 2, -scale / 2, 0, far)
    const display = new THREE.MeshBasicMaterial({ map: rt.texture, transparent: true, opacity, depthWrite: false })
    return { rt, rtBlur, plane, quadGeo, blurPlane, quadCam, depth, hBlur, vBlur, cam, display }
  }, [resolution, scale, far, color, opacity])

  useEffect(
    () => () => {
      res.rt.dispose()
      res.rtBlur.dispose()
      res.plane.dispose()
      res.quadGeo.dispose()
      res.depth.dispose()
      res.hBlur.dispose()
      res.vBlur.dispose()
      res.display.dispose()
    },
    [res],
  )

  const count = useRef(0)
  // a few forced renders after mount / refresh so late-mounting props are captured
  const force = useRef(3)
  useEffect(() => {
    force.current = 3
  }, [refresh, res, animating])

  const blurPass = (amount: number) => {
    const { blurPlane, hBlur, vBlur, rt, rtBlur, quadCam } = res
    blurPlane.material = hBlur
    hBlur.uniforms.tDiffuse.value = rt.texture
    hBlur.uniforms.h.value = amount / 256
    gl.setRenderTarget(rtBlur)
    gl.render(blurPlane, quadCam)
    blurPlane.material = vBlur
    vBlur.uniforms.tDiffuse.value = rtBlur.texture
    vBlur.uniforms.v.value = amount / 256
    gl.setRenderTarget(rt)
    gl.render(blurPlane, quadCam)
  }

  useFrame(() => {
    const g = group.current
    if (!g) return
    count.current++
    const due = animating && count.current % Math.max(1, every) === 0
    if (force.current <= 0 && !due) return
    if (force.current > 0) force.current--
    const bg = scene.background
    const om = scene.overrideMaterial
    g.visible = false
    scene.background = null
    scene.overrideMaterial = res.depth
    gl.setRenderTarget(res.rt)
    gl.clear()
    gl.render(scene, res.cam)
    blurPass(blur)
    if (smooth) blurPass(blur * 0.4)
    gl.setRenderTarget(null)
    g.visible = true
    scene.overrideMaterial = om
    scene.background = bg
  })

  return (
    <group ref={group} position={position} rotation-x={Math.PI / 2}>
      <mesh geometry={res.plane} material={res.display} scale={[1, -1, 1]} rotation={[-Math.PI / 2, 0, 0]} />
      <primitive object={res.cam} />
    </group>
  )
}
