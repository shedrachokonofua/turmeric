import { createApi, type ProjectSummary, type TurmericApi } from './api';

export type ThemeMode = 'system' | 'light' | 'dark';

class AppStore {
  token = $state('');
  authed = $state(false);
  bootstrapped = $state(false);
  oidcEnabled = $state(false);
  authError = $state('');
  actorLabel = $state('');
  projects = $state<ProjectSummary[]>([]);
  activeProjectId = $state('');
  rangeHours = $state(24 * 7);
  themeMode = $state<ThemeMode>('system');
  systemDark = $state(false);

  resolvedTheme = $derived<'light' | 'dark'>(
    this.themeMode === 'system' ? (this.systemDark ? 'dark' : 'light') : this.themeMode,
  );

  sinceIso = $derived(new Date(Date.now() - this.rangeHours * 3600 * 1000).toISOString());

  activeProject = $derived(
    this.projects.find((p) => p.id === this.activeProjectId) ?? null,
  );

  api: TurmericApi = $derived(
    createApi(this.token, () => {
      this.authed = false;
      this.authError = 'Session expired. Please sign in again.';
    }),
  );

  initTheme() {
    if (typeof window === 'undefined') return;
    const saved = localStorage.getItem('turmeric_theme');
    if (saved === 'light' || saved === 'dark' || saved === 'system') {
      this.themeMode = saved;
    }
    const mq = window.matchMedia('(prefers-color-scheme: dark)');
    this.systemDark = mq.matches;
    const apply = () => {
      document.documentElement.dataset.theme = this.resolvedTheme;
    };
    apply();
    mq.addEventListener('change', (e) => {
      this.systemDark = e.matches;
      apply();
    });
  }

  setTheme(mode: ThemeMode) {
    this.themeMode = mode;
    if (typeof window !== 'undefined') {
      localStorage.setItem('turmeric_theme', mode);
      document.documentElement.dataset.theme = this.resolvedTheme;
    }
  }

  selectProject(id: string) {
    this.activeProjectId = id;
    if (typeof window !== 'undefined') {
      localStorage.setItem('turmeric_project', id);
    }
  }

  async bootstrap() {
    if (typeof window === 'undefined') return;
    try {
      const res = await fetch('/auth/config');
      if (res.ok) {
        const cfg = (await res.json()) as { oidc_enabled?: boolean };
        this.oidcEnabled = Boolean(cfg.oidc_enabled);
      }
    } catch {
      // ignore
    }
    const stored = sessionStorage.getItem('turmeric_token') ?? '';
    await this.authenticate(stored);
    this.bootstrapped = true;
  }

  async authenticate(candidateToken: string) {
    this.authError = '';
    const client = createApi(candidateToken, () => {});
    try {
      const me = await client.me();
      this.token = candidateToken;
      if (candidateToken) {
        sessionStorage.setItem('turmeric_token', candidateToken);
      }
      this.actorLabel = me.actor;
      this.projects = me.projects;
      if (me.projects.length > 0 && !this.activeProjectId) {
        const savedProj = localStorage.getItem('turmeric_project');
        this.activeProjectId =
          me.projects.find((p) => p.id === savedProj)?.id ?? me.projects[0].id;
      }
      this.authed = true;
    } catch (e) {
      if (candidateToken) {
        this.authError = e instanceof Error ? e.message : 'Authentication failed';
      }
      this.authed = false;
    }
  }

  signOut() {
    if (typeof window !== 'undefined') {
      sessionStorage.removeItem('turmeric_token');
    }
    this.token = '';
    this.authed = false;
    this.projects = [];
    this.activeProjectId = '';
    if (this.oidcEnabled && typeof window !== 'undefined') {
      window.location.href = '/auth/logout';
    }
  }
}

export const appState = new AppStore();
