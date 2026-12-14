from util import dependency_guard


def main():
  """Application entry point."""
  # Runs first: util.dependency_guard uses only the standard library, so the
  # lockfile check finishes before any third-party package is imported.
  dependency_guard.run_startup_check()

  # util.run_logger also uses only the standard library. Start-up warnings
  # logged from here on are kept and written into the first run log.
  from util import run_logger

  run_logger.capture_startup_logs()

  from util.tls import configure_os_truststore

  configure_os_truststore()

  from ui.exchange_online_ui import MigrationEstimatorTool

  # Configure High DPI scaling if necessary (Windows)
  try:
    from ctypes import windll

    windll.shcore.SetProcessDpiAwareness(1)
  except Exception:
    pass

  app = MigrationEstimatorTool()
  app.mainloop()


if __name__ == "__main__":
  main()
