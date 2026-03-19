import sys
import os

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from classes.visualcrossing import VisualCrossing
import requests as req
from prefect import task, flow
import pandas as pd

visual_crossing_api = VisualCrossing()

@task(log_prints=True)
def extract():
    print("Extracting data from Visual Crossing API...")
    endpoint = visual_crossing_api.build_endpoint()
    playload = visual_crossing_api.build_playload()
    res = req.get(endpoint, params=playload)
    raw_data = pd.DataFrame.from_dict(res.json())
    print(raw_data)
    return raw_data

@task(log_prints=True)
def transform(data):
    print("Transforming data...")
    days = data['days'].to_dict()
    df_days = data.from_dict(days, orient='index')

    ls_hours = df_days['hours'].to_list()
    df_hours = pd.DataFrame(ls_hours[0])
    df_transform = df_hours[df_hours.columns[:6].delete(1)]
    df_transform['date'] = df_days['datetime'].to_string()
    print(df_transform)
    return df_transform

@task(log_prints=True)
def load(data):
    print("Loading data into database...")
    visual_crossing_api.load_data(data)
    print("Data loaded successfully.")
    pass

@flow(log_prints=True)
def flow_weather_api():
    try:
        extract_data = extract()
        transform_data = transform(extract_data)
        load(transform_data)
    except Exception as e:
        print("error: ", e)

if __name__ == "__main__":
    flow_weather_api.deploy(
        name="docker_deployment",
        cron="10,20,30,40,50 * * * *",
        work_pool_name="docker-pool",
        image="flow-deploy:test",
        push=False,
        build=False,
        job_variables={
            "auto_remove": True
        }
    )