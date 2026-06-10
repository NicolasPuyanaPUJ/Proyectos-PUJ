# Análisis ICFES vs. Acceso a Internet — Clúster Spark

**Pontificia Universidad Javeriana** · Procesamiento de Alto Volumen de Datos
**Proyecto de Investigación Big Data**
**Análisis del impacto del acceso a internet en los resultados ICFES por municipio**

**Integrantes:**
Juan Esteban Garzón · Simón Márquez · Nicolás Puyana · Samuel Clavijo

**Profesor:**
John Corredor

---

## Resumen del proyecto

Este proyecto analiza la relación entre el **acceso a internet**, el **nivel socioeconómico**, la **vulnerabilidad territorial** y los **resultados ICFES Saber 11** a nivel municipal en Colombia.

El objetivo principal es construir un análisis basado en datos que permita identificar municipios donde la baja conectividad puede estar asociada con bajos resultados educativos, con el fin de apoyar la priorización de intervenciones públicas en conectividad, educación y equidad territorial.

El procesamiento se ejecutó con **Apache Spark** sobre un clúster distribuido, utilizando **PySpark**, Spark SQL y Spark MLlib para realizar limpieza, integración, análisis exploratorio, modelado predictivo, clustering e índices de priorización.

---

## Contexto de negocio

Colombia enfrenta una brecha estructural en el acceso a oportunidades educativas. Esta brecha no depende únicamente de la disponibilidad de instituciones educativas, sino también del acceso a recursos digitales, especialmente internet.

El acceso a internet se ha convertido en un recurso fundamental para el aprendizaje moderno. Sin embargo, los municipios colombianos presentan diferencias muy marcadas en conectividad. Mientras grandes centros urbanos como Bogotá, Medellín o Cali tienen altos niveles de cobertura, muchos municipios rurales y periféricos presentan penetraciones muy bajas del servicio.

Esta desigualdad digital puede estar relacionada con diferencias en el desempeño académico, medido a través de las pruebas **Saber 11**, principal indicador nacional de calidad educativa en Colombia.

---

## Problema central

El Ministerio de Educación ha identificado una posible relación entre la baja cobertura de internet en algunos municipios y el bajo rendimiento académico de sus estudiantes en las pruebas ICFES Saber 11.

Sin embargo, esta relación requiere ser analizada de forma sistemática con datos abiertos, procesamiento distribuido y técnicas analíticas que permitan entender si la conectividad realmente se asocia con mejores resultados educativos o si su efecto está mediado por factores como pobreza, zona geográfica, vulnerabilidad social o acceso a educación superior.

El problema se aborda desde cuatro dimensiones:

1. **Dimensión digital:** municipios con baja cobertura de internet fijo.
2. **Dimensión educativa:** municipios con puntajes ICFES inferiores al promedio nacional.
3. **Dimensión socioeconómica:** pobreza y vulnerabilidad como factores que amplifican la brecha educativa.
4. **Dimensión de política pública:** necesidad de priorizar municipios con base en evidencia de datos.

---

## Objetivo de negocio

Diseñar un plan de análisis basado en evidencia que permita identificar los municipios colombianos donde existe mayor relación entre bajo acceso a internet, vulnerabilidad socioeconómica y bajo rendimiento ICFES, con el fin de apoyar decisiones de política pública orientadas a mejorar la equidad educativa.

Para esto, el proyecto busca:

* Caracterizar la distribución territorial del acceso a internet.
* Analizar los resultados ICFES a nivel municipal.
* Relacionar conectividad, pobreza, educación superior y desempeño académico.
* Identificar municipios vulnerables y municipios resilientes.
* Construir modelos predictivos para estimar puntajes ICFES.
* Agrupar municipios mediante clustering para proponer estrategias diferenciadas.
* Crear un Índice de Vulnerabilidad Educativa, IVE, para priorizar intervención pública.

---

## ¿Qué se hizo en el clúster?

Todo el pipeline se ejecutó con **PySpark** en un servidor del clúster, leyendo y escribiendo información en el sistema de archivos compartido `/Almacen`.

El procesamiento se realizó en el cuaderno:

`Proyecto_ICFES(3).ipynb`

El flujo de trabajo ejecutado fue el siguiente:

### 1. Configuración de la sesión Spark

Se creó una `SparkSession` con configuración de memoria para procesamiento distribuido:

* 4 GB de memoria para el driver.
* 4 GB de memoria para los executors.
* Uso de PySpark como lenguaje principal.
* Uso de Spark SQL para consultas y transformaciones.
* Uso de Spark MLlib para modelos de machine learning.
* Configuración de `matplotlib` con backend `Agg`, debido a que el clúster no tiene interfaz gráfica.
* Exportación de gráficas en formato `.png` hacia:

`/Almacen/outputs_eda`

---

### 2. Infraestructura de procesamiento

La arquitectura de procesamiento planteada en el proyecto corresponde a un clúster Apache Spark distribuido, compuesto por:

* Un nodo maestro.
* Tres nodos trabajadores.
* Sistema operativo Linux.
* Apache Spark 3.4.x.
* Python 3.10.
* Procesamiento distribuido mediante PySpark.
* Almacenamiento compartido para datasets y salidas del análisis.

Esta infraestructura permite procesar grandes volúmenes de datos, realizar agregaciones municipales, ejecutar uniones entre datasets y aplicar algoritmos de machine learning de forma distribuida.

---

## Datasets utilizados

La selección de datos responde directamente al objetivo del proyecto: analizar la relación entre conectividad, pobreza, contexto educativo y resultados ICFES.

### 1. Internet fijo por municipio — MinTIC

Fuente principal para medir conectividad digital.

Contiene información sobre:

* Año y trimestre.
* Departamento.
* Municipio.
* Código DIVIPOLA.
* Proveedor del servicio.
* Tecnología de conexión.
* Velocidad de subida.
* Velocidad de bajada.
* Número de accesos.
* Segmento de mercado.

Esta fuente permite analizar cobertura, calidad del servicio, evolución temporal y diferencias territoriales en conectividad.

---

### 2. Resultados ICFES Saber 11

Fuente principal para medir desempeño académico.

Contiene información sobre:

* Municipio.
* Departamento.
* Institución educativa.
* Año de aplicación.
* Puntaje global.
* Componentes evaluados: matemáticas, lectura crítica, ciencias, inglés y sociales.

En el pipeline se cargaron archivos `.txt` correspondientes a cinco departamentos:

* Amazonas.
* Bogotá.
* Meta.
* Atlántico.
* Nariño.

Los archivos fueron concatenados con `union()` y dejados en caché para optimizar el procesamiento.

---

### 3. Datos de vulnerabilidad socioeconómica — UNIDOS / DPS

Usados como proxy de pobreza y vulnerabilidad social.

Incluyen información asociada a:

* Municipio.
* Departamento.
* Puntaje o clasificación socioeconómica.
* Estrato.
* Condición de beneficiario.
* Características demográficas.
* Variables de vulnerabilidad del hogar.

Aunque en la Entrega 1 se planteó inicialmente el uso de pobreza municipal del DANE, en la ejecución se utilizó el dataset de **UNIDOS/DPS** como aproximación operativa de vulnerabilidad social.

---

### 4. Educación superior por municipio — MEN

Fuente utilizada para aproximar la oferta educativa y el capital académico territorial.

Incluye información sobre:

* Año.
* Departamento.
* Municipio.
* Código municipal.
* Niveles de formación.
* Número de instituciones de educación superior.
* Oferta técnica, tecnológica, universitaria y posgradual.

Esta variable permite complementar el análisis, ya que la presencia de oferta educativa puede relacionarse con mejores condiciones académicas municipales.

---

## Limpieza y transformación de datos

El pipeline aplicó varios procesos de preparación antes del análisis:

### Filtros aplicados

1. **Filtro temporal:**
   Se trabajó principalmente con datos entre **2018 y 2023**, buscando coherencia temporal entre las fuentes.

2. **Filtro de municipios con información suficiente:**
   Se conservaron municipios con datos válidos de ICFES y conectividad.

3. **Tratamiento de valores extremos:**
   Se revisaron puntajes ICFES atípicos para reducir distorsiones estadísticas.

---

### Transformaciones realizadas

1. **Normalización de texto:**
   Los nombres de municipios y departamentos fueron convertidos a minúsculas, sin tildes y con formato homogéneo.

2. **Estandarización de código DIVIPOLA:**
   Los códigos municipales fueron llevados a longitud fija de 5 dígitos.

3. **Agregación municipal:**
   Cada fuente fue agregada a nivel de municipio para permitir la integración de los datasets.

4. **Cálculo de variables de conectividad:**
   Se construyeron indicadores como accesos de internet, velocidad promedio e índice relativo de conectividad.

5. **Agregación de resultados ICFES:**
   Los resultados fueron resumidos a nivel municipal y temporal.

6. **Tratamiento de nulos:**
   Se imputaron valores faltantes mediante estrategias como:

   * Mediana departamental para variables numéricas.
   * Moda para variables categóricas como zona urbano/rural.
   * Imputación por contexto territorial cuando fue posible.

---

## JOIN maestro

Después de limpiar y transformar cada fuente, se construyó un dataset maestro mediante uniones entre las fuentes disponibles.

El proceso integró:

* Internet fijo.
* Resultados ICFES.
* Datos de vulnerabilidad socioeconómica.
* Educación superior.

La unión se realizó principalmente a nivel municipal, usando nombres normalizados y código DIVIPOLA cuando estaba disponible.

El resultado fue una base consolidada de **126 municipios**, lista para análisis exploratorio, preguntas de negocio y modelado.

---

## Análisis exploratorio de datos, EDA

Se desarrollaron ocho análisis principales:

### 1. Estadísticos descriptivos generales

Se calcularon medidas como media, mediana, desviación estándar, mínimos y máximos para variables clave:

* Puntaje global ICFES.
* Accesos a internet.
* Velocidades de conexión.
* Variables socioeconómicas.
* Indicadores de educación superior.

---

### 2. ICFES por quintil de conectividad

Los municipios fueron agrupados en quintiles según nivel de conectividad.

Este análisis permitió observar si los municipios con mayor acceso a internet tienden a presentar mejores resultados ICFES.

---

### 3. Top 10 y Bottom 10 municipios por ICFES

Se identificaron los municipios con mayor y menor desempeño académico.

Esto permitió analizar extremos del comportamiento educativo y detectar posibles municipios rezagados o sobresalientes.

---

### 4. Matriz de correlación

Se calcularon correlaciones entre variables como:

* ICFES global.
* Acceso a internet.
* Vulnerabilidad socioeconómica.
* Estrato.
* Oferta de educación superior.
* Variables de conectividad.

---

### 5. Distribución geográfica de la conectividad

Se analizó la concentración territorial del acceso a internet.

El análisis mostró diferencias importantes entre zonas urbanas, municipios capitales y territorios periféricos o rurales.

---

### 6. Evolución temporal de la conectividad

Se revisó la evolución del acceso a internet en el tiempo, especialmente para el periodo 2018–2023.

Este análisis permitió observar cambios de conectividad antes, durante y después del periodo de pandemia.

---

### 7. Estrato socioeconómico vs. ICFES

Se analizó la relación entre estrato, vulnerabilidad social y resultados ICFES.

El objetivo fue evaluar si el acceso a internet explica por sí solo el desempeño académico o si está mediado por condiciones socioeconómicas.

---

### 8. Municipios vulnerables

Se identificaron municipios con:

* Baja conectividad.
* Bajo desempeño ICFES.
* Alta vulnerabilidad socioeconómica.

Estos municipios fueron considerados prioritarios para intervención pública.

---

## Preguntas de negocio

El análisis se orientó alrededor de ocho preguntas principales:

1. ¿Existe una correlación estadísticamente significativa entre el acceso a internet y el puntaje promedio ICFES por municipio?

2. ¿Qué municipios presentan un rendimiento ICFES superior al esperado dado su nivel de conectividad?

3. ¿Cómo influye la pobreza o vulnerabilidad socioeconómica en la relación entre internet e ICFES?

4. ¿Qué regiones concentran la mayor brecha entre conectividad y rendimiento educativo?

5. ¿Cómo ha evolucionado la brecha digital educativa entre 2018 y 2023?

6. ¿Qué componentes del ICFES presentan mayor relación con el acceso a internet?

7. ¿Qué perfil de municipio predice mejor puntajes ICFES bajos?

8. ¿Es posible agrupar municipios en clústeres con características similares para diseñar estrategias diferenciadas?

---

## Preparación para modelado

Antes de aplicar modelos, se realizó una fase de preparación de variables:

* `VectorAssembler` para construir vectores de características.
* Normalización Min-Max.
* Estandarización Z-score.
* Diagnóstico de multicolinealidad mediante VIF.
* Codificación One-Hot para variables categóricas como zona urbano/rural.
* Separación de datos en conjuntos de entrenamiento y prueba.

---

## Machine Learning con Spark MLlib

Se aplicaron dos enfoques principales:

### 1. Regresión lineal

Se entrenó un modelo de regresión lineal para predecir el puntaje ICFES municipal a partir de variables de conectividad, vulnerabilidad y contexto educativo.

Resultado general:

* El modelo tuvo un desempeño limitado.
* El R² aproximado en test fue de **0.12**.
* Esto indica que el puntaje ICFES no puede explicarse únicamente con conectividad y variables socioeconómicas básicas.

La conclusión principal es que el desempeño educativo es multicausal y requiere variables adicionales como calidad docente, infraestructura escolar, inversión educativa, ruralidad, composición institucional y condiciones familiares.

---

### 2. K-Means Clustering

Se aplicó K-Means para agrupar municipios según su perfil de conectividad, vulnerabilidad y desempeño educativo.

Configuración general:

* Número de clústeres: **k = 4**.
* Silhouette aproximado: **0.71**.

El clustering permitió identificar grupos de municipios con perfiles diferenciados, por ejemplo:

* Municipios con alta conectividad y alto desempeño.
* Municipios con baja conectividad y bajo desempeño.
* Municipios vulnerables con desempeño inferior.
* Municipios resilientes con desempeño superior al esperado.

---

## Índice de Vulnerabilidad Educativa, IVE

Se construyó un índice compuesto para priorizar municipios críticos.

El IVE combina tres dimensiones principales:

* Resultado ICFES.
* Nivel de conectividad.
* Vulnerabilidad socioeconómica.

En la ejecución del análisis se utilizó una ponderación orientada a priorización educativa:

* ICFES: 40 %.
* Conectividad: 40 %.
* SISBEN / vulnerabilidad: 20 %.

Este índice permite ordenar municipios según su necesidad potencial de intervención, priorizando aquellos con bajo rendimiento académico, baja conectividad y mayor vulnerabilidad social.

---

## Resultados clave

Los principales hallazgos del análisis fueron:

* La relación entre internet e ICFES es **positiva**, pero en la muestra ejecutada resultó **débil y no significativa**.

* La correlación aproximada entre conectividad e ICFES fue de **r ≈ 0.16**, con **p ≈ 0.07**.

* El acceso a internet parece tener mayor efecto en municipios pobres o vulnerables que en municipios con mejores condiciones socioeconómicas.

* Bogotá aparece como un **outlier**, ya que concentra altos niveles de conectividad y desempeño, lo que puede distorsionar promedios nacionales o regionales.

* Algunos municipios, especialmente en Nariño, muestran comportamientos **resilientes**, es decir, logran resultados mejores de lo esperado pese a no tener los mayores niveles de conectividad.

* El desempeño académico es claramente **multicausal**. La conectividad importa, pero no explica por sí sola las diferencias en resultados ICFES.

* Los modelos simples no logran capturar toda la complejidad del fenómeno educativo.

---

## Conclusiones

El análisis confirma que el acceso a internet es una variable relevante para estudiar el desempeño educativo, pero no debe interpretarse como la única causa de los resultados ICFES.

La evidencia sugiere que la conectividad funciona como un habilitador educativo, especialmente en contextos vulnerables. Sin embargo, sus efectos dependen de otros factores como pobreza, ruralidad, oferta educativa, condiciones institucionales y capital social del municipio.

Desde una perspectiva de política pública, los resultados permiten proponer una estrategia de intervención diferenciada:

* Priorizar municipios con baja conectividad y bajo ICFES.
* Identificar municipios resilientes para estudiar buenas prácticas.
* Evitar decisiones basadas únicamente en promedios nacionales.
* Diseñar políticas territoriales según perfiles de municipios.
* Complementar la inversión en internet con fortalecimiento educativo integral.

---

## Tecnologías utilizadas

* Apache Spark.
* PySpark.
* Spark SQL.
* Spark MLlib.
* pandas.
* matplotlib.
* seaborn.
* scipy.
* statsmodels.
* Python 3.10.
* Sistema de archivos compartido `/Almacen`.

---

## Cómo ejecutar el proyecto

Para ejecutar el análisis se requiere acceso al clúster y a los datasets almacenados en `/Almacen`.

Pasos generales:

1. Ingresar al servidor del clúster.

2. Verificar que los datasets estén disponibles en `/Almacen`.

3. Abrir el cuaderno:

   `Proyecto_ICFES(3).ipynb`

4. Ejecutar las celdas en orden.

5. Revisar las salidas generadas en:

   `/Almacen/outputs_eda`

Las salidas incluyen tablas, métricas, análisis estadísticos y gráficas en formato `.png`.

---

## Referencias

* DANE. Encuesta de Calidad de Vida e indicadores de pobreza multidimensional.
* ICFES. Resultados Saber 11.
* MinTIC. Boletín Trimestral de las TIC y datos de conectividad.
* Ministerio de Educación Nacional, MEN. Información de educación superior.
* DPS. Información de beneficiarios y vulnerabilidad social.
* Apache Software Foundation. Documentación oficial de Apache Spark.
* CEPAL. Estudios sobre digitalización y educación en América Latina.
* McKinsey Global Institute. Digital globalization: The new era of global flows.
