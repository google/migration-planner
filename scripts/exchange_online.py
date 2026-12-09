from util.tls import configure_os_truststore

configure_os_truststore()

from ui.exchange_online_ui import MigrationEstimatorTool
from util import dependency_guard


def main():
  """Application entry point."""
  dependency_guard.run_startup_check()

  from ui.exchange_online_ui import MigrationEstimatorTool
  import urllib3

  # Suppress SSL warnings for cleaner console output
  urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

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
