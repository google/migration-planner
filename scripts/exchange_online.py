from util.tls import configure_os_truststore

configure_os_truststore()

from ui.exchange_online_ui import MigrationEstimatorTool


def main():
  """Application entry point."""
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