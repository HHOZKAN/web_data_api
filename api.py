import requests

# Il faut remplacer le lien ci dessous par le lien de l'API
# que vous souhaitez pour récupérer les données en JSON
reponse = requests.get("https://catfact.ninja/fact")
donnees = reponse.json()
print(donnees["fact"])
