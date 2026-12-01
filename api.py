import requests

reponse = requests.get("https://catfact.ninja/fact")
donnees = reponse.json()
print(donnees["fact"])
