import os

import requests


def slack_alert(
    text: str,
    channel: str,
) -> None:
    requests.post(
        "https://slack.com/api/chat.postMessage",
        data={
            "token": os.environ["SLACK_TOKEN"],
            "channel": channel,
            "text": text,
        },
    )
