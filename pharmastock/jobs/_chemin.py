"""Ajoute la racine du projet au chemin Python, pour lancer un job avec : python jobs/xx.py"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
