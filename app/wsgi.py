"""本地开发入口：python3 -m app.wsgi 或 flask --app app run。"""

from . import create_app

app = create_app()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8000, debug=False)
