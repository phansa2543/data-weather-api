import pandas as pd
class VisualCrossing:

    time_periods = ['today', 'yesterday', 'monthtodate', 'yeartodate']
    include = ['hours', 'days', 'minutes', 'current']
    unit_group = ['us', 'uk', 'metric', 'base']

    def __init__(self):

        from prefect.blocks.system import Secret

        self.url = Secret.load('visual-crossing-api-url').get()
        self.api_key = Secret.load('visual-crossing-api-key').get()

    def _get_api_key(self): return self.api_key

    def build_endpoint(self, time_periods=time_periods[1]):
        return f'{self.url}{time_periods}'

    def build_playload(self, unit_group=unit_group[2], include=include[0]):
        return {
                    'key': VisualCrossing()._get_api_key(),
                    'unitGroup': unit_group,
                    'include': include,
                    'contentType': 'json'
                }
    
    def load_data(self, data):
        import sqlite3 as db
        conn = db.connect('my_database.db')
        data.to_sql('weather', conn, if_exists='replace', index=False)
        conn.commit()
        conn.close()
        pass