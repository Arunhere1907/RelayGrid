"use client";

import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useState,
  type ReactNode,
} from "react";
import type { ThemeMode } from "@/lib/types";
import { getApiBaseUrl } from "@/lib/api";

export interface ToastItem {
  id: string;
  tone: "success" | "error" | "info";
  title: string;
  description?: string;
}

interface AppContextValue {
  theme: ThemeMode;
  toggleTheme: () => void;
  setTheme: (theme: ThemeMode) => void;
  sidebarCollapsed: boolean;
  toggleSidebarCollapsed: () => void;
  commandOpen: boolean;
  setCommandOpen: (open: boolean) => void;
  sendEventOpen: boolean;
  setSendEventOpen: (open: boolean) => void;
  toasts: ToastItem[];
  notify: (toast: Omit<ToastItem, "id">) => void;
  dismissToast: (id: string) => void;
  apiBaseUrl: string;
  apiStatus: "checking" | "healthy" | "offline";
  apiVersion: number;
  refreshApiConnection: () => void;
}

const AppContext = createContext<AppContextValue | null>(null);
const THEME_KEY = "relaygrid.theme";
const COLLAPSED_KEY = "relaygrid.sidebar_collapsed";

export function AppProvider({ children }: { children: ReactNode }) {
  const [theme, setThemeState] = useState<ThemeMode>("dark");
  const [sidebarCollapsed, setSidebarCollapsed] = useState(false);
  const [commandOpen, setCommandOpen] = useState(false);
  const [sendEventOpen, setSendEventOpen] = useState(false);
  const [toasts, setToasts] = useState<ToastItem[]>([]);
  const [apiBaseUrl, setApiBaseUrlState] = useState("");
  const [apiStatus, setApiStatus] = useState<"checking" | "healthy" | "offline">("checking");
  const [apiVersion, setApiVersion] = useState(0);

  useEffect(() => {
    const savedTheme = window.localStorage.getItem(THEME_KEY);
    const activeTheme: ThemeMode = savedTheme === "light" || savedTheme === "dark" ? savedTheme : "dark";
    document.documentElement.setAttribute("data-theme", activeTheme);
    const collapsed = window.localStorage.getItem(COLLAPSED_KEY) === "1";
    const base = getApiBaseUrl();
    const timer = window.setTimeout(() => {
      setThemeState(activeTheme);
      setSidebarCollapsed(collapsed);
      setApiBaseUrlState(base);
    }, 0);
    return () => window.clearTimeout(timer);
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    let mounted = true;
    const base = getApiBaseUrl();

    if (!base) {
      const timer = window.setTimeout(() => {
        if (!mounted) return;
        setApiBaseUrlState("");
        setApiStatus("offline");
      }, 0);
      return () => {
        mounted = false;
        window.clearTimeout(timer);
      };
    }

    fetch(`${base}/health`, { signal: controller.signal })
      .then((res) => {
        if (!mounted) return;
        setApiBaseUrlState(base);
        setApiStatus(res.ok ? "healthy" : "offline");
      })
      .catch(() => {
        if (!mounted || controller.signal.aborted) return;
        setApiBaseUrlState(base);
        setApiStatus("offline");
      });

    return () => {
      mounted = false;
      controller.abort();
    };
  }, [apiVersion]);

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
        event.preventDefault();
        setCommandOpen((prev) => !prev);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  const setTheme = useCallback((next: ThemeMode) => {
    setThemeState(next);
    window.localStorage.setItem(THEME_KEY, next);
    document.documentElement.setAttribute("data-theme", next);
  }, []);

  const toggleTheme = useCallback(() => {
    setTheme(theme === "dark" ? "light" : "dark");
  }, [setTheme, theme]);

  const toggleSidebarCollapsed = useCallback(() => {
    setSidebarCollapsed((prev) => {
      const next = !prev;
      window.localStorage.setItem(COLLAPSED_KEY, next ? "1" : "0");
      return next;
    });
  }, []);

  const dismissToast = useCallback((id: string) => {
    setToasts((prev) => prev.filter((item) => item.id !== id));
  }, []);

  const notify = useCallback(
    (toast: Omit<ToastItem, "id">) => {
      const id = `${Date.now()}-${Math.random().toString(36).slice(2, 7)}`;
      setToasts((prev) => [...prev.slice(-3), { ...toast, id }]);
      window.setTimeout(() => {
        setToasts((prev) => prev.filter((item) => item.id !== id));
      }, 4500);
    },
    [],
  );

  const refreshApiConnection = useCallback(() => {
    setApiVersion((v) => v + 1);
  }, []);

  const value = useMemo<AppContextValue>(
    () => ({
      theme,
      toggleTheme,
      setTheme,
      sidebarCollapsed,
      toggleSidebarCollapsed,
      commandOpen,
      setCommandOpen,
      sendEventOpen,
      setSendEventOpen,
      toasts,
      notify,
      dismissToast,
      apiBaseUrl,
      apiStatus,
      apiVersion,
      refreshApiConnection,
    }),
    [
      theme,
      toggleTheme,
      setTheme,
      sidebarCollapsed,
      toggleSidebarCollapsed,
      commandOpen,
      sendEventOpen,
      toasts,
      notify,
      dismissToast,
      apiBaseUrl,
      apiStatus,
      apiVersion,
      refreshApiConnection,
    ],
  );

  return <AppContext.Provider value={value}>{children}</AppContext.Provider>;
}

export function useApp(): AppContextValue {
  const ctx = useContext(AppContext);
  if (!ctx) throw new Error("useApp must be used inside AppProvider");
  return ctx;
}
