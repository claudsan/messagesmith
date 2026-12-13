import { Minus, Square, X, Layers, Radio, Sun, Moon } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { setAppLanguage, type AppLanguage } from '@/i18n';
import { useAppStore } from '@/store/useAppStore';
import logoDark from '@/assets/brand/logo.png';
import logoLight from '@/assets/brand/logo-white.png';

export function TitleBar() {
  const { t, i18n } = useTranslation();
  const { activeModule, setActiveModule, theme, toggleTheme, fontSize, setFontSize } = useAppStore();

  return (
    <header className="app-drag flex h-14 shrink-0 items-center justify-between border-b border-line bg-panel px-4">
      {/* Marca MessageSmith */}
      <div className="flex items-center gap-3">
        <img
          src={theme === 'dark' ? logoDark : logoLight}
          alt="MessageSmith"
          className="h-9 w-auto rounded object-contain"
        />
      </div>

      {/* Alternador de Módulo Principal (Kafka <-> RabbitMQ) */}
      <div className="app-no-drag flex items-center rounded-lg border border-line bg-shell p-1">
        <button
          type="button"
          onClick={() => setActiveModule('kafka')}
          className={`flex items-center gap-1.5 rounded-md px-3.5 py-1.5 text-xs font-medium transition-colors ${activeModule === 'kafka'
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
          className={`flex items-center gap-1.5 rounded-md px-3.5 py-1.5 text-xs font-medium transition-colors ${activeModule === 'rabbitmq'
            ? 'bg-forge-gradient text-white shadow-brand'
            : 'text-fg-muted hover:text-fg'
            }`}
        >
          <Layers className="h-3.5 w-3.5" />
          RabbitMQ
        </button>
      </div>

      {/* Controle de Fonte + Idioma + Tema + Controles nativos da janela */}
      <div className="app-no-drag flex items-center gap-1.5">
        <select
          value={i18n.language}
          onChange={(e) => setAppLanguage(e.target.value as AppLanguage)}
          aria-label="Language"
          className="mr-1 rounded-md border border-line bg-shell px-2 py-1 font-mono text-[11px] text-fg focus:border-brand focus:outline-none"
        >
          <option value="pt-BR">🇧🇷 PT-BR</option>
          <option value="en">🇺🇸 EN</option>
          <option value="es-ES">🇪🇸 ES-ES</option>
        </select>

        <div className="mr-1 flex items-center rounded-md border border-line bg-shell px-1 py-0.5 font-mono text-[11px]">
          <button
            type="button"
            onClick={() => setFontSize(fontSize - 1)}
            title={t('titlebar.fontDecrease')}
            className="rounded px-1.5 py-0.5 text-fg-muted hover:bg-hover hover:text-fg"
          >
            A-
          </button>
          <button
            type="button"
            onClick={() => setFontSize(15)}
            title={t('titlebar.fontReset')}
            className="px-1.5 text-[10px] text-fg-muted hover:text-fg"
          >
            {fontSize}px
          </button>
          <button
            type="button"
            onClick={() => setFontSize(fontSize + 1)}
            title={t('titlebar.fontIncrease')}
            className="rounded px-1.5 py-0.5 text-fg-muted hover:bg-hover hover:text-fg"
          >
            A+
          </button>
        </div>

        <button
          type="button"
          onClick={toggleTheme}
          title={theme === 'dark' ? t('titlebar.switchToLight') : t('titlebar.switchToDark')}
          className="mr-1 rounded p-1.5 text-fg-muted hover:bg-hover hover:text-fg"
          aria-label={theme === 'dark' ? t('titlebar.switchToLight') : t('titlebar.switchToDark')}
        >
          {theme === 'dark' ? <Sun className="h-4 w-4" /> : <Moon className="h-4 w-4" />}
        </button>
        <button
          type="button"
          onClick={() => window.messagesmith?.app.minimize()}
          className="rounded p-1.5 text-fg-muted hover:bg-hover hover:text-fg"
          aria-label={t('titlebar.minimize')}
        >
          <Minus className="h-4 w-4" />
        </button>
        <button
          type="button"
          onClick={() => window.messagesmith?.app.maximize()}
          className="rounded p-1.5 text-fg-muted hover:bg-hover hover:text-fg"
          aria-label={t('titlebar.maximize')}
        >
          <Square className="h-3.5 w-3.5" />
        </button>
        <button
          type="button"
          onClick={() => window.messagesmith?.app.close()}
          className="rounded p-1.5 text-fg-muted hover:bg-danger/20 hover:text-danger"
          aria-label={t('titlebar.close')}
        >
          <X className="h-4 w-4" />
        </button>
      </div>
    </header>
  );
}
