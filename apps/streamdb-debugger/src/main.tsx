import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import {
  Link,
  Outlet,
  RouterProvider,
  createRootRoute,
  createRoute,
  createRouter,
} from "@tanstack/react-router";
import { TanStackRouterDevtools } from "@tanstack/react-router-devtools";
import { EventsPage } from "./pages/EventsPage";
import { DiffPage } from "./pages/DiffPage";
import { useStreamStore } from "./hooks";
import { ConnectionBadge } from "./ui";
import "./styles.css";

function RootLayout() {
  const store = useStreamStore();
  return (
    <div className="app-shell">
      <header className="topbar">
        <div>
          <p className="eyebrow">Durable State Stream · StreamDB</p>
          <h1>Git Range Diff Debugger</h1>
        </div>
        <div className="topbar-right">
          <ConnectionBadge status={store.status} />
          <nav>
            <Link to="/" activeOptions={{ exact: true }} activeProps={{ className: "active" }}>
              Events
            </Link>
            <Link to="/diff" activeProps={{ className: "active" }}>
              Files &amp; Diff
            </Link>
          </nav>
        </div>
      </header>
      <Outlet />
      <TanStackRouterDevtools />
    </div>
  );
}

const rootRoute = createRootRoute({ component: RootLayout });

type EventsSearch = { seq?: number };

const eventsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/",
  validateSearch: (search: Record<string, unknown>): EventsSearch => {
    const seq = Number(search.seq);
    return Number.isFinite(seq) ? { seq } : {};
  },
  component: EventsPage,
});

const diffRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/diff",
  component: DiffPage,
});

const routeTree = rootRoute.addChildren([eventsRoute, diffRoute]);

const router = createRouter({ routeTree, defaultPreload: "intent" });

declare module "@tanstack/react-router" {
  interface Register {
    router: typeof router;
  }
}

const rootElement = document.getElementById("root");
if (!rootElement) throw new Error("Missing root element");

createRoot(rootElement).render(
  <StrictMode>
    <RouterProvider router={router} />
  </StrictMode>,
);
