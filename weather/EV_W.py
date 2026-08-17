import argparse
from typing import Any
import requests
import logging
import dotenv
from dataclasses import dataclass, asdict
from rich.table import Table
import json
import csv
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime

from textual.app import App, ComposeResult
from textual.widgets import DataTable, Header, Footer, Button, RichLog, Label, Input, Static
from textual.containers import Container, Horizontal, Vertical
from textual.binding import Binding


@dataclass
class CP:
    id: str
    city: str
    temp: float | None = None
    lat: float | None = None
    lon: float | None = None

class TextualLogHandler(logging.Handler):
    def __init__(self, rich_log_widget: RichLog):
        super().__init__()
        self.rich_log = rich_log_widget
        self.setFormatter(logging.Formatter('%(asctime)s > %(message)s', datefmt='%H:%M:%S'))

    def emit(self, record):
        self.rich_log.write(self.format(record))

class WeatherApp(App):
    # Key bindings for keyboard navigation
    BINDINGS = [
        Binding("tab", "focus_next", "Next Focus"),
        Binding("shift+tab", "focus_previous", "Prev Focus"),
        Binding("q", "quit", "Quit"),
    ]

    CSS = """
    /* --- Global "Old School" Styles --- */
    Screen {
        background: black;
        color: white;
    }

    /* Override default widget colors to be monochrome */
    Button {
        width: 100%;
        background: black;
        color: white;
        border: solid white;
        margin-bottom: 1;
    }

    /* Invert colors when a button is focused/selected */
    Button:focus, Button:hover {
        background: white;
        color: black;
        text-style: bold;
    }

    Input {
        background: black;
        color: white;
        border: solid white;
        margin-bottom: 1;
    }
    Input:focus {
        border: double white;
    }

    /* --- Layout Specifics --- */
    #main-layout {
        height: 100%;
        width: 100%;
        border: solid white;
    }

    #top-pane {
        width: 100%;
        height: 70%;
        border-bottom: solid white;
    }

    #left-pane {
        width: 50%;
        height: 100%;
        border-right: solid white;
        align: center middle;
    }

    #inner-left-pane {
        width: 80%;
        height: auto;
    }

    #right-pane {
        width: 50%;
        height: 100%;
        align: center middle;
        padding-right: 2;
    }

    RichLog {
        background: black;
        color: white;
        border: none;
        padding: 1;
    }

    #table {
        width: 70%;
    }
"""
    def __init__(self, key: str, central_url: str, *args, **kwargs):
        self.key = key
        self.central_url = central_url
        self.cps: dict[str, CP] = {}
        self.last_update = datetime.now()

        super().__init__(*args, **kwargs)

    def compose(self) -> ComposeResult:
        yield Header(show_clock=True)

        with Vertical(id="main-layout"):
            with Horizontal(id="top-pane"):
                with Vertical(id="left-pane"):
                    with Container(id="inner-left-pane"):
                        yield Label("READ FILE")
                        yield Input(placeholder="File name...", id="input_filename")

                        yield Label("CHANGE MANUALLY")
                        yield Input(placeholder="CP ID...", id="input_cp_id")
                        yield Input(placeholder="City...", id="input_city")
                        yield Button("Change CP's city", id="btn_change")
                        yield Button("Delete CP", id="btn_delete")

                with Container(id="right-pane"):
                    yield Static("", id="table")

            rl = RichLog(wrap=True, highlight=False, markup=True, id="log_output")
            rl.can_focus = False
            yield rl

        yield Footer()

    def on_mount(self) -> None:
        """Initialize logging and focus."""
        log_widget = self.query_one("#log_output", RichLog)

        file_input = self.query_one("#input_filename", Input)
        file_input.value = "weather/cities.csv"

        self.update_table()

        # Setup Logger
        logger = logging.getLogger("retro_logger")
        logger.setLevel(logging.DEBUG)
        handler = TextualLogHandler(log_widget)
        logger.addHandler(handler)
        self.logger = logger

        self.logger.info("System Initialized.")

        self.set_interval(4.0, self.update_weather)

        # Set initial focus to the input box so you can type immediately
        self.query_one("#input_filename").focus()

    def on_input_submitted(self, event: Input.Submitted) -> None:
        if event.input.id != "input_filename":
            return

        try:
            with open(event.input.value, newline="", encoding="utf-8") as file:
                reader = csv.reader(file)
                for id, city in reader:
                    cp = CP(id, city)
                    self.cps[id] = cp
            self.logger.info(f"File {event.input.value} loaded correctly")
            self.update_weather()
        except Exception as e:
            self.logger.error(f"Couldn't read the file {event.input.value}: {e}")

    def on_button_pressed(self, event: Button.Pressed) -> None:
        id = self.query_one("#input_cp_id", Input).value
        city = self.query_one("#input_city", Input).value
        if event.button.id == "btn_change":
            cp = CP(id, city)
            self.cps[id] = cp
            self.update_temp(self.cps[id])
            self.update_table()
        elif event.button.id == "btn_delete":
            if self.cps.get(id):
                self.cps.pop(id)
            self.update_table()
        return

    def update_weather(self) -> None:
        if not self.cps.values(): return

        if (datetime.now() - self.last_update).total_seconds() < 4: return

        self.last_update = datetime.now()
        self.logger.info('Updating temperatures...')

        with ThreadPoolExecutor(max_workers=5) as executor:
            futures = [
                executor.submit(self.update_temp, cp)
                for cp in self.cps.values()
            ]

            for future in as_completed(futures):
                future.result()

        self.update_table()

        payload = {"cps": []}
        for cp in self.cps.values():
            payload["cps"].append({"id": cp.id, "temp": cp.temp})

        try:
            resp = requests.post(f"{self.central_url}/weather/update", json=payload, verify=False, timeout=1)
            if resp.status_code != 200:
                self.logger.error('Received error code from central: ', resp.json())
        except Exception as e:
            self.logger.error(f"Error conectando con central ({self.central_url}): {e}")


    def update_table(self) -> None:
        static = self.query_one("#table", Static)
        table = Table(expand=True, header_style="bold white on #333333", box=None)

        # Define columns (ratio=1 means they share space equally)
        table.add_column("CP ID", justify="left", ratio=1)
        table.add_column("City", justify="center", ratio=2)
        table.add_column("Temp", justify="center", ratio=2)

        even = False
        # Add your rows
        for cp in self.cps.values():
            style = "white on #111111" if even else "white on black"
            table.add_row(cp.id, cp.city, str(cp.temp), style=style)
            even = not even

        if not self.cps.values():
            table.add_row("-", "-", "-", style="white on black")

        static.content = table

    def get_coords(self, cp: CP):
        query_params = {"q": cp.city, "limit": 1, "appid": self.key}
        try:
            resp = requests.get(f"http://api.openweathermap.org/geo/1.0/direct", params=query_params, timeout=1)
            resp.raise_for_status()
            geo = resp.json()

            cp.lat = geo[0].get("lat")
            cp.lon = geo[0].get("lon")
        except Exception as e:
            print(f"Error fetching data from Openweather: {e}")

    # Returns a tuple: temperature, country, city
    def update_temp(self, cp: CP):
        if not cp.lat or not cp.lon:
            self.get_coords(cp)
        query_params = {"lat": cp.lat, "lon": cp.lon, "units": "metric", "appid": self.key}
        try:
            resp = requests.get(f"https://api.openweathermap.org/data/2.5/weather", params=query_params, timeout=1)
            resp.raise_for_status()
            data = resp.json()

            cp.temp = float((data.get("main") or {}).get("temp") or "")
        except Exception as e:
            print(f"Error fetching data from Openweather: {e}")

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="EV_CP_M")
    parser.add_argument("--central-url", required=True, default="https://localhost:5002", help="URL Central")
    return parser.parse_args()

if __name__ == "__main__":
    args = parse_args()
    dotenv.load_dotenv()
    key = dotenv.dotenv_values().get("API_KEY")
    if not key:
        print("Use a .env file to specify Openweather's API key under the \"API_KEY\" name")
    else:
        app = WeatherApp(key, args.central_url)
        app.run()
