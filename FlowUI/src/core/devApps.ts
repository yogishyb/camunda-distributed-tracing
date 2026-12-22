// The path selects the application in each tab, even when the other backend is offline.
export const devApps = [
  {
    application: 'gateway',
    name: 'Flow Gateway',
    contextPath: '/flow-gateway',
    backendContextPath: '/flow-gateway',
    target: 'http://127.0.0.1:8081',
  },
  {
    application: 'studio',
    name: 'Flow Studio',
    contextPath: '/flow-studio',
    backendContextPath: '/flow-studio',
    target: 'http://127.0.0.1:8092',
  },
] as const;
