# -*- coding: utf-8 -*-
from localconfig import local_mysql_db, local_mysql_host, local_mysql_password, local_mysql_port, local_mysql_user
from mysql_store import MySQLStore


class LicenseDB(object):
    def __init__(self):
        self.store = MySQLStore(local_mysql_host, local_mysql_port, local_mysql_user, local_mysql_password, local_mysql_db)

    def get_license_term_by_key(self, key):
        return self.store.license_term(key)

    def get_license_info_by_key(self, license_key):
        license_info = self.store.license_info(license_key)
        license_info.pop('key', None)
        return license_info

    def get_license_category_by_key(self, license_key):
        return self.store.license_category(license_key)
