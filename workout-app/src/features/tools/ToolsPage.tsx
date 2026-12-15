/**
 * /tools and /tools/:tool (plates | e1rm | warmup). Each tool is deep-linkable;
 * the hub is a plain list, no "pro" framing.
 */
import { Redirect, useParams } from 'wouter'
import { routes, type ToolId } from '@/app/routes'
import { useStrings } from '@/i18n'
import { CalculatorIcon, StackIcon, TrendUpIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { PageHeader } from '@/ui/PageHeader'
import { E1rmTool } from './E1rmTool'
import { PlatesTool } from './PlatesTool'
import { toolStrings } from './strings'
import { WarmupTool } from './WarmupTool'

const TOOLS: ToolId[] = ['plates', 'e1rm', 'warmup']

export default function ToolsPage() {
  const { tool } = useParams<{ tool?: string }>()
  if (tool === 'plates') return <PlatesTool />
  if (tool === 'e1rm') return <E1rmTool />
  if (tool === 'warmup') return <WarmupTool />
  if (tool) return <Redirect to={routes.tools()} replace />
  return <ToolsHub />
}

function ToolsHub() {
  const t = useStrings(toolStrings)
  const meta: Record<ToolId, { label: string; desc: string; icon: React.ReactNode }> = {
    plates: { label: t.plates, desc: t.platesDesc, icon: <StackIcon /> },
    e1rm: { label: t.e1rm, desc: t.e1rmDesc, icon: <CalculatorIcon /> },
    warmup: { label: t.warmup, desc: t.warmupDesc, icon: <TrendUpIcon /> },
  }
  return (
    <>
      <PageHeader title={t.title} back={routes.exercises} />
      <ListGroup>
        {TOOLS.map((id) => (
          <ListRow key={id} icon={meta[id].icon} label={meta[id].label} description={meta[id].desc} href={routes.tools(id)} />
        ))}
      </ListGroup>
    </>
  )
}
