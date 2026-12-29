"use client";

import { AlertCircle, CheckCircle2, Info, X } from "lucide-react";
import { useApp } from "@/components/providers/app-provider";

export function ToastViewport() {
  const { toasts, dismissToast } = useApp();
  if (toasts.length === 0) return null;

  return (
    <div className="toast-viewport" aria-live="polite" aria-atomic="false">
      {toasts.map((toast) => (
        <div key={toast.id} className={`toast ${toast.tone}`} role="status">
          {toast.tone === "success" ? (
            <CheckCircle2 size={16} style={{ color: "var(--success)", flexShrink: 0, marginTop: 1 }} />
          ) : toast.tone === "error" ? (
            <AlertCircle size={16} style={{ color: "var(--danger)", flexShrink: 0, marginTop: 1 }} />
          ) : (
            <Info size={16} style={{ color: "var(--accent-text)", flexShrink: 0, marginTop: 1 }} />
          )}
          <div className="toast-body">
            <strong>{toast.title}</strong>
            {toast.description && <span>{toast.description}</span>}
          </div>
          <button
            type="button"
            className="icon-btn"
            style={{ width: 22, height: 22 }}
            aria-label="Dismiss notification"
            onClick={() => dismissToast(toast.id)}
          >
            <X size={13} />
          </button>
        </div>
      ))}
    </div>
  );
}
