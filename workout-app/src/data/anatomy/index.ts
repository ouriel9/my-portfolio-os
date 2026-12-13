/**
 * Anatomy and regional-work data (V3-SPEC §8): the region atlas, the source table, one work map per
 * library exercise and set-up, the derived lists and volume credit, and the display rules. No
 * rendering here; `src/demo3d` paints what `displayRegions` returns.
 */
export * from './regions'
export * from './sources'
export * from './workMap'
export * from './clipVariants'
export { DEFAULT_WORK_MAPS, VARIANT_WORK_MAPS, WORK_MAPS, clipWorkMap, workMapFor, workMapsOf } from './workMaps'
export * from './derived'
export * from './display'
