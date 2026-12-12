import fastf1

from src.config import enable_fastf1_cache


class TelemetryAnalyzer:
    """
    Telemetrie haute frequence d'une seance (FastF1).
    Sert a comparer les meilleurs tours de deux pilotes.
    """

    def __init__(self, year, round_num, session_type='Q'):
        self.year = year
        self.round = round_num
        self.session_type = session_type
        self.session = None

    def load_session(self, laps=True, telemetry=True, weather=False):
        """Charge la seance (tours et telemetrie)."""
        enable_fastf1_cache()
        self.session = fastf1.get_session(self.year, self.round, self.session_type)
        self.session.load(laps=laps, telemetry=telemetry, weather=weather)
        return self.session

    def get_driver_fastest_lap(self, driver_code):
        """Meilleur tour d'un pilote et sa telemetrie."""
        if not self.session:
            self.load_session()

        lap = self.session.laps.pick_driver(driver_code).pick_fastest()
        if lap is None:
            return None, None

        telemetry = lap.get_telemetry().add_distance()
        return lap, telemetry

    def compare_drivers(self, driver_a, driver_b):
        """
        Telemetrie des meilleurs tours de deux pilotes.
        Renvoie {pilote: {'lap', 'telemetry'}}, ou None si une donnee manque.
        """
        lap_a, tel_a = self.get_driver_fastest_lap(driver_a)
        lap_b, tel_b = self.get_driver_fastest_lap(driver_b)

        if tel_a is None or tel_b is None:
            return None

        return {
            driver_a: {'lap': lap_a, 'telemetry': tel_a},
            driver_b: {'lap': lap_b, 'telemetry': tel_b}
        }

if __name__ == "__main__":
    # Exemple : qualifications d'Abu Dhabi 2021
    analyzer = TelemetryAnalyzer(2021, 22, 'Q')
    comparison = analyzer.compare_drivers('VER', 'HAM')

    if comparison:
        print(f"Loaded telemetry for {list(comparison.keys())}")
        ver_tel = comparison['VER']['telemetry']
        print(f"Verstappen peak speed: {ver_tel['Speed'].max()} km/h")
        print(ver_tel[['Distance', 'Speed', 'Throttle', 'Brake']].head())
    else:
        print("Could not load comparison data.")
