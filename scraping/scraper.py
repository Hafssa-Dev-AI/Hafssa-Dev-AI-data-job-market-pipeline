import os
from pathlib import Path
from dotenv import load_dotenv

import requests
from urllib.parse import urljoin
from bs4 import BeautifulSoup
import pandas as pd
import re
import time
import random
from minio import Minio  # <-- ÉTAPE 1 : Importation de MinIO
import io                # <-- Pour gérer le flux de données en mémoire

# Load environment variables from the project root
PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")

# MinIO configuration
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY")
MINIO_SECURE = os.getenv("MINIO_SECURE", "false").lower() == "true"
MINIO_BRONZE_BUCKET = os.getenv("MINIO_BRONZE_BUCKET", "raw")

# Validate required configuration
if not all([MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY]):
    raise ValueError("Missing required MinIO configuration in .env")

# 1. Configuration des listes globales pour collecter les données
titres = []
job_ids = []
job_urls = [] 
entreprises = []
dates_pub = []
dates_ferm = []
etudes = []
descriptions = []
mots_cles_enregistres = []
sources = []

# Liste complète de vos mots-clés stratégiques pour le Master
mots_cles = [
    "data", 
    "big data", 
    "data engineer", 
    "data analyst", 
    "data scientist", 
    "business intelligence",
    "machine learning",           
    "intelligence artificielle"   
]

headers = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
}

print("🚀 DÉMARRAGE DU PIPELINE D'INGESTION BIG DATA (REKRUTE) 🚀")
print("="*65)

# 2. Boucle principale sur chaque mot-clé
for keywords in mots_cles:
    print(f"\n🔍 Analyse de la pagination pour le mot-clé : [{keywords}]")
    
    # URL de la première page pour détecter dynamiquement le nombre de pages
    url_premiere_page = f"https://www.rekrute.com/offres.html?s=1&p=1&o=1&query={keywords}&keyword={keywords}"
    nb_pages = 1  # Valeur de sécurité par défaut si la pagination n'existe pas (1 seule page)
    
    try:
        res_init = requests.get(url_premiere_page, headers=headers)
        if res_init.status_code == 200:
            soup_init = BeautifulSoup(res_init.text, "html.parser")
            pagination_div = soup_init.find("div", class_="pagination")
            
            if pagination_div:
                # Extraction du texte "sur X" (ex: sur 8, sur 1)
                span_jobs = pagination_div.find("span", class_="jobs")
                if span_jobs:
                    texte_jobs = span_jobs.text.strip()
                    match = re.search(r'sur\s+(\d+)', texte_jobs)
                    if match:
                        nb_pages = int(match.group(1))
                else:
                    # Extraction depuis la dernière option du menu déroulant select
                    select_page = pagination_div.find("select")
                    if select_page:
                        options = select_page.find_all("option")
                        if options:
                            nb_pages = int(options[-1].text.strip())
                            
        print(f"📈 Mode Dynamique : {nb_pages} page(s) détectée(s). Lancement de la collecte...")
    except Exception as e:
        print(f"⚠️ Erreur de détection pour [{keywords}], repli sur 1 page par défaut : {e}")

    # 3. Boucle secondaire sur le nombre exact et dynamique de pages pour CE mot-clé
    for page in range(1, nb_pages + 1):
        url = f"https://www.rekrute.com/offres.html?s=1&p={page}&o=1&query={keywords}&keyword={keywords}"
        print(f"  └── 📥 Scraping de la page {page}/{nb_pages}...")
        
        try:
            response = requests.get(url, headers=headers)
            if response.status_code != 200:
                print(f"  ⚠️ Échec de chargement de la page {page} (Code: {response.status_code})")
                continue
                
            soup = BeautifulSoup(response.text, "html.parser")
            offres = soup.find_all("li", class_="post-id")
            
            # 4. Extraction des informations de chaque offre trouvée sur la page
            for offre in offres:
                # Extraction du Titre et Ville brute
                titre_node = offre.find("a", class_="titreJob")
                job_id = offre.get("id")
                job_url = (
                     urljoin("https://www.rekrute.com", titre_node.get("href"))
                     if titre_node and titre_node.get("href")
                     else None
                           )
                titres.append(titre_node.text.strip() if titre_node else "Non spécifié")
                job_ids.append(job_id)
                job_urls.append(job_url)
                # Extraction de l'Entreprise
                img_node = offre.find("img", class_="photo")
                if img_node and 'alt' in img_node.attrs:
                    entreprise = img_node['alt'].strip()
                else:
                    comp_node = offre.find("a", class_="company")
                    entreprise = comp_node.text.strip() if comp_node else "Entreprise Partenaire"
                entreprises.append(entreprise)
                
                # Extraction des Dates (Publication & Fermeture)
                em_date = offre.find("em", class_="date")
                if em_date:
                    spans = em_date.find_all("span")
                    p_date = spans[0].text.strip() if len(spans) > 0 else "Non spécifiée"
                    f_date = spans[1].text.strip() if len(spans) > 1 else "Non spécifiée"
                else:
                    p_date, f_date = "Non spécifiée", "Non spécifiée"
                dates_pub.append(p_date)
                dates_ferm.append(f_date)
                
                # Extraction du Niveau d'études requis
                lien_etude = offre.find("a", href=lambda href: href and "studyLevelId" in href)
                etudes.append(lien_etude.text.strip() if lien_etude else "Non spécifié")
                
                # Extraction des compétences IA / Résumé textuel
                divs_info = offre.find_all("div", class_="info")
                desc_texte = "Pas de description"
                for div in divs_info:
                    if div.find("img", src=lambda src: src and "aiiconrose" in src):
                        span_desc = div.find("span")
                        if span_desc:
                            desc_texte = " ".join(span_desc.text.split())
                        break
                if desc_texte == "Pas de description" and divs_info:
                    span_desc = divs_info[-1].find("span")
                    if span_desc:
                        desc_texte = " ".join(span_desc.text.split())
                descriptions.append(desc_texte)
                
                # Ajout des métadonnées de traçabilité
                mots_cles_enregistres.append(keywords)
                sources.append("ReKrute")
                
            # Pause éthique pour respecter les serveurs de ReKrute
            time.sleep(random.uniform(0.6, 1.5))
            
        except Exception as e:
            print(f"  ❌ Erreur critique lors du traitement de la page {page}: {e}")

# 5. Création du DataFrame unique consolidé
df_total = pd.DataFrame({
    "titre_et_ville_brut": titres,
    "entreprise": entreprises,
    "date_publication": dates_pub,
    "date_fermeture": dates_ferm,
    "niveau_etudes": etudes,
    "description_competences_ia": descriptions,
    "mot_cle_recherche": mots_cles_enregistres,
    "site_source": sources,
    "job_id": job_ids,
    "job_url": job_urls,
})

# 6. Enregistrement en local (sécurité et sauvegarde historique)
df_total.to_csv("offres_data_maroc.csv", index=False, encoding='utf-8-sig')

print("\n" + "="*65)
print(f"🎉 TOUTES LES DONNÉES ONT ÉTÉ CONSOLIDÉES AVEC SUCCÈS !")
print(f"📊 Volume final du jeu de données brut : {len(df_total)} offres d'emploi collectées.")
print("="*65)


# 🚀 ÉTAPE 2 : CHARGEMENT DANS LE DATA LAKE (MINIO)
print("\n🔄 Transfert du fichier CSV vers la couche Bronze de MinIO...")

try:
    # Conversion du DataFrame en mémoire sous forme de flux binaire (sans réécrire sur le disque)
    csv_buffer = io.BytesIO()
    df_total.to_csv(csv_buffer, index=False, encoding="utf-8-sig")
    csv_buffer.seek(0)

    # Connexion au client MinIO local
    minio_client = Minio(
      MINIO_ENDPOINT,
      access_key=MINIO_ACCESS_KEY,
      secret_key=MINIO_SECRET_KEY,
      secure=MINIO_SECURE
     )

    # Création automatique du bucket 'raw' (Bronze) s'il n'existe pas
    bucket_name = MINIO_BRONZE_BUCKET
    if not minio_client.bucket_exists(bucket_name):
        minio_client.make_bucket(bucket_name)
        print(f"📦 Bucket '{bucket_name}' créé avec succès.")

    # Envoi du flux vers MinIO
    minio_client.put_object(
        bucket_name=bucket_name,
        object_name="offres_data_maroc.csv",
        data=csv_buffer,
        length=csv_buffer.getbuffer().nbytes,
        content_type="application/csv"
    )

    print("🚀 REUSSITE : 'offres_data_maroc.csv' a été chargé avec succès dans la couche Bronze (MinIO) !")

except Exception as e:
    print(f"⚠️ ALERTE : Données sauvegardées en local mais échec de l'envoi vers MinIO.")
    print(f"Détail de l'erreur : {e}")
    

