# Fuente oficial y traslado

Única fuente de código y datos: https://github.com/josehidalgoc-cpu/PMD---Data-Engineering.

Checkout: D:\AfterRain; rama feature/afterrain-integracion, descendiente de a08ba63240569820422616c768e1f84b8f832984. Se ejecutó git fetch origin y se comprobó origin/main. No se copió .git ni se unieron historiales independientes. Se integraron módulos funcionales y cambios compartidos revisados desde el trabajo de Justin, preservando todos los datos originales publicados y el trabajo fuente de ambos integrantes.

El staging anterior nació de 4432f24. Su recuperación posterior de a08ba63 solo incluyó cartografía, CHIRPS y MSP; raw-data-init.sh enumeraba exactamente esos tres directorios. Por ello no eran procesados Open-Meteo, Sentinel-1 ni población, aunque sí estaban en el Git oficial. No eran archivos ausentes del remoto ni punteros LFS. El informe anterior confundió la cobertura de su snapshot con la del repositorio.

La auditoría actual registra cada archivo, hash y cobertura en evidencias/fuentes-repositorio.json y el traslado en evidencias/traslado.json. Los informes anteriores se conservan como antecedentes históricos y no acreditan las pruebas de este checkout.
