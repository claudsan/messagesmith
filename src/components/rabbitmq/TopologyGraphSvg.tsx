import type { RabbitTopologyGraph } from '@shared/types';

export function TopologyGraphSvg({ topology }: { topology: RabbitTopologyGraph }) {
  const exchanges = topology.exchanges.slice(0, 8);
  const queues = topology.queues.slice(0, 8);
  const rows = Math.max(exchanges.length, queues.length, 1);
  const height = Math.max(220, rows * 56 + 40);

  const exPos = new Map<string, { x: number; y: number }>();
  const qPos = new Map<string, { x: number; y: number }>();

  exchanges.forEach((e, i) => exPos.set(e.name, { x: 160, y: 40 + i * 56 }));
  queues.forEach((q, i) => qPos.set(q.name, { x: 540, y: 40 + i * 56 }));

  return (
    <div className="mb-4 overflow-x-auto rounded-lg border border-line bg-shell p-3">
      <svg width={740} height={height} className="mx-auto block">
        <defs>
          <marker
            id="arrow-forge"
            viewBox="0 0 10 10"
            refX="8"
            refY="5"
            markerWidth="6"
            markerHeight="6"
            orient="auto-start-reverse"
          >
            <path d="M 0 1 L 10 5 L 0 9 z" fill="var(--accent-cyan)" />
          </marker>
        </defs>

        {/* Bindings */}
        {topology.bindings.map((b, idx) => {
          const from = exPos.get(b.source);
          const to = b.destinationType === 'queue' ? qPos.get(b.destination) : exPos.get(b.destination);
          if (!from || !to) return null;
          const midX = (from.x + 80 + to.x - 80) / 2;
          const midY = (from.y + to.y) / 2 - 4;
          return (
            <g key={`${b.source}-${b.destination}-${idx}`}>
              <line
                x1={from.x + 80}
                y1={from.y}
                x2={to.x - 85}
                y2={to.y}
                stroke="var(--accent-cyan)"
                strokeWidth="1.5"
                strokeOpacity="0.7"
                markerEnd="url(#arrow-forge)"
              />
              {b.routingKey && (
                <text
                  x={midX}
                  y={midY}
                  textAnchor="middle"
                  fontSize="10"
                  fill="var(--text-secondary)"
                  className="font-mono"
                >
                  {b.routingKey}
                </text>
              )}
            </g>
          );
        })}

        {/* Exchanges */}
        {exchanges.map((e) => {
          const p = exPos.get(e.name)!;
          return (
            <g key={e.name} transform={`translate(${p.x - 80}, ${p.y - 18})`}>
              <rect
                width={160}
                height={36}
                rx={8}
                fill="var(--bg-elevated)"
                stroke="var(--accent-purple)"
                strokeWidth={1.5}
              />
              <text x={10} y={15} fontSize="11" fontWeight="600" fill="var(--text-primary)" className="font-mono">
                {e.name.slice(0, 18)}
              </text>
              <text x={10} y={28} fontSize="9" fill="var(--accent-purple)" className="font-mono">
                exchange:{e.type}
              </text>
            </g>
          );
        })}

        {/* Queues */}
        {queues.map((q) => {
          const p = qPos.get(q.name)!;
          return (
            <g key={q.name} transform={`translate(${p.x - 80}, ${p.y - 18})`}>
              <rect
                width={170}
                height={36}
                rx={8}
                fill="var(--bg-elevated)"
                stroke="var(--accent-blue)"
                strokeWidth={1.5}
              />
              <text x={10} y={15} fontSize="11" fontWeight="600" fill="var(--text-primary)" className="font-mono">
                {q.name.slice(0, 20)}
              </text>
              <text x={10} y={28} fontSize="9" fill="var(--text-secondary)" className="font-mono">
                {q.messagesTotal} msgs • {q.consumers} cons
              </text>
            </g>
          );
        })}
      </svg>
    </div>
  );
}
