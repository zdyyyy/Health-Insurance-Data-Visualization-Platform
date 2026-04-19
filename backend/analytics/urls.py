from django.urls import path

from . import views

urlpatterns = [
    path("health/", views.health),
    path("overview/", views.overview),
    path("clustering/", views.clustering),
    path("regions/", views.regions),
    path("correlations/", views.correlations),
    path("premium-buckets/", views.premium_buckets),
    path("pipeline/", views.pipeline),
]
