from util import dependency_guard


def main():
  """Application entry point."""
  # Runs first: util.dependency_guard uses only the standard library, so the
  # lockfile check finishes before any third-party package is imported.
  dependency_guard.run_startup_check()

  from util.tls import configure_os_truststore

  configure_os_truststore()

  from ui.chats_ui import ChatMigrationEstimatorTool

  # Configure High DPI scaling if necessary (Windows)
  try:
    from ctypes import windll

    windll.shcore.SetProcessDpiAwareness(1)
  except Exception:
    pass

  app = ChatMigrationEstimatorTool()
  app.mainloop()


if __name__ == "__main__":
  main()
