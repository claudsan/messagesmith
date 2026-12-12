/** @type {import('tailwindcss').Config} */
export default {
  content: ['./index.html', './src/**/*.{js,ts,jsx,tsx}'],
  theme: {
    extend: {
      colors: {
        shell: 'var(--bg-canvas)',
        panel: 'var(--bg-surface)',
        elevated: 'var(--bg-elevated)',
        hover: 'var(--bg-hover)',
        line: {
          DEFAULT: 'var(--border-line)',
          focus: 'var(--border-focus)',
        },
        fg: {
          DEFAULT: 'var(--text-primary)',
          muted: 'var(--text-secondary)',
          subtle: 'var(--text-subtle)',
        },
        brand: {
          DEFAULT: 'var(--accent-purple)',
          hover: 'var(--accent-purple-hover)',
          cyan: 'var(--accent-cyan)',
          blue: 'var(--accent-blue)',
          soft: 'var(--accent-soft)',
        },
        ok: '#10B981',
        warn: 'var(--accent-blue)',
        danger: '#EF4444',
        info: 'var(--accent-cyan)',
      },
      fontFamily: {
        sans: ['"Inter Variable"', 'Inter', '-apple-system', 'BlinkMacSystemFont', '"Segoe UI"', 'sans-serif'],
        mono: ['"JetBrains Mono Variable"', '"JetBrains Mono"', '"Fira Code"', 'monospace'],
      },
      boxShadow: {
        brand: '0 1px 0 rgba(255,255,255,0.18) inset, 0 6px 18px -6px rgba(139,92,246,0.45)',
        panel: '0 24px 60px -20px rgba(0,0,0,0.45), 0 0 0 1px var(--border-line)',
      },
    },
  },
  plugins: [],
};
