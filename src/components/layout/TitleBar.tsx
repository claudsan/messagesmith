import { Minus, Square, X, Layers, Radio, Sun, Moon } from 'lucide-react';
import { useAppStore } from '@/store/useAppStore';
import logoDark from '@/assets/brand/logo.png';
import logoLight from '@/assets/brand/logo-white.png';

export function TitleBar() {
  const { activeModule, setActiveModule, theme, toggleTheme } = useAppStore();

  return (
    <header className="app-drag flex h-11 shrink-0 items-center justify-between border-b border-line bg-panel px-3">
      {/* Marca MessageSmith */}
      <div className="flex items-center gap-2.5">
        <img
          src={theme === 'dark' ? logoDark : logoLight}
          alt="MessageSmith"
          className="h-7 w-auto rounded object-contain"
        />
        <span className="text-sm font-semibold tracking-tight text-fg">
          Message<span className="text-forge-gradient font-bold">Smith</span>
        </span>
        <span className="hidden rounded border border-line bg-elevated px-1.5 py-0.5 font-mono text-[10px] text-fg-muted sm:inline-block">
          LOCAL KAFKA &amp; RABBITMQ FORGE
        </span>
      </div>

      {/* Alternador de Módulo Principal (Kafka <-> RabbitMQ) */}
      <div className="app-no-drag flex items-center rounded-lg border border-line bg-shell p-0.5">
        <button
          type="button"
          onClick={() => setActiveModule('kafka')}
          className={`flex items-center gap-1.5 rounded-md px-3 py-1 text-xs font-medium transition-colors ${
            activeModule === 'kafka'
              ? 'bg-forge-gradient text-white shadow-brand'
              : 'text-fg-muted hover:text-fg'
          }`}
        >
          <Radio className="h-3.5 w-3.5" />
          Apache Kafka
        </button>
        <button
          type="button"
          onClick={() => setActiveModule('rabbitmq')}
          className={`flex items-center gap-1.5 rounded-md px-3 py-1 text-xs font-medium transition-colors ${
            activeModule === 'rabbitmq'
              ? 'bg-forge-gradient text-white shadow-brand'
              : 'text-fg-muted hover:text-fg'
          }`}
        >
          <Layers className="h-3.5 w-3.5" />
          RabbitMQ
        </button>
      </div>

      {/* Tema Claro/Escuro + Controles nativos da janela */}
      <div className="app-no-drag flex items-center gap-1">
        <button
          type="button"
          onClick={toggleTheme}
          title={theme === 'dark' ? 'Alternar para tema claro' : 'Alternar para tema escuro'}
          className="mr-1 rounded p-1.5 text-fg-muted hover:bg-hover hover:text-fg"
          aria-label="Alternar tema"
        >
          {theme === 'dark' ? <Sun className="h-3.5 w-3.5" /> : <Moon className="h-3.5 w-3.5" />}
        </button>
        <button
          type="button"
          onClick={() => window.messagesmith?.app.minimize()}
          className="rounded p-1.5 text-fg-muted hover:bg-hover hover:text-fg"
          aria-label="Minimizar"
        >
          <Minus className="h-3.5 w-3.5" />
        </button>
        <button
          type="button"
          onClick={() => window.messagesmith?.app.maximize()}
          className="rounded p-1.5 text-fg-muted hover:bg-hover hover:text-fg"
          aria-label="Maximizar"
        >
          <Square className="h-3 w-3" />
        </button>
        <button
          type="button"
          onClick={() => window.messagesmith?.app.close()}
          className="rounded p-1.5 text-fg-muted hover:bg-danger/20 hover:text-danger"
          aria-label="Fechar"
        >
          <X className="h-3.5 w-3.5" />
        </button>
      </div>
    </header>
  );
}
