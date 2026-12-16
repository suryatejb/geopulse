# Sign-in settings for the Airflow UI (Flask AppBuilder, "FAB", auth manager).
#
# - Users sign in with a user name and password kept in Airflow's database. The only
#   user is "admin", created at start-up from a Kubernetes Secret (its password is a
#   Terraform random_password, never written to a file or printed).
# - Visitors who are not signed in may look but not touch: they get the Viewer role
#   (DAGs, runs, task logs; no triggering, no settings). That is what lets the
#   documentation screenshots be taken without a password, like Grafana's.
# The UI is never exposed outside the cluster: no Service of type LoadBalancer, no
# Ingress. It is reached only with `kubectl port-forward` on 127.0.0.1.
from flask_appbuilder.const import AUTH_DB

AUTH_TYPE = AUTH_DB
AUTH_ROLE_PUBLIC = "Viewer"
WTF_CSRF_ENABLED = True
