/**
 * Class-name joiner. Falsy values are dropped; objects/arrays work like clsx.
 *
 *   <div className={cn('px-4', active && 'text-ink', { 'opacity-40': disabled })} />
 */
import { clsx, type ClassValue } from 'clsx'

export type { ClassValue }

export function cn(...inputs: ClassValue[]): string {
  return clsx(inputs)
}
