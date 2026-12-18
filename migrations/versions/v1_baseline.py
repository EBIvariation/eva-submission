"""Create the EVAPRO V1 schema."""

from pathlib import Path

from alembic import op
from sqlalchemy import DDL

revision = 'v1'
down_revision = None
branch_labels = None
depends_on = None


def upgrade():
    sql = Path(__file__).with_name('v1_upgrade.sql').read_text(encoding='utf-8')
    op.execute(DDL(sql.rstrip().rstrip(';')))
