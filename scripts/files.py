from util.tls import configure_os_truststore

configure_os_truststore()

from ui.files_ui import FileMigrationEstimatorTool


def main():
  """Application entry point."""
  # Configure High DPI scaling if necessary (Windows)
  try:
    from ctypes import windll

    windll.shcore.SetProcessDpiAwareness(1)
  except Exception:
    pass

  app = FileMigrationEstimatorTool()
  app.mainloop()


if __name__ == "__main__":
  main()