FROM fedora:37 AS base
RUN dnf -y update
RUN dnf -y install procps-ng iproute psmisc mc less findutils strace


FROM base AS postgres
RUN groupadd -g 1000 postgres && \
    useradd -u 1000 -g 1000 postgres   #postgres doesn't want to be run as root
RUN dnf -y install https://download.postgresql.org/pub/repos/yum/reporpms/F-37-x86_64/pgdg-fedora-repo-latest.noarch.rpm
RUN dnf -y install postgresql14-server postgresql14-contrib glibc-langpack-en

EXPOSE 5432

COPY create-table.sql /
RUN mkdir /data && mkdir /data/data && chown postgres:postgres -R /data && chmod -R 0750 /data
USER postgres
RUN /usr/pgsql-14/bin/initdb /data/data
RUN sed -i "s/#listen_addresses.*/listen_addresses='*'/" /data/data/postgresql.conf
RUN echo -e '\nhost all all 0.0.0.0/0 md5\nhost all all ::/0 md5\n' >>/data/data/pg_hba.conf
RUN /usr/pgsql-14/bin/postgres -c listen_addresses='' -D /data/data & sleep 5 &&\
    createuser test &&\
    createdb -O test test &&\
    psql -U test test < /create-table.sql &&\
    echo "ALTER USER test PASSWORD 'test'" | psql -U test test &&\
    killall postgres &&\
    sleep 5  #lol
VOLUME /data

ENTRYPOINT ["/usr/pgsql-14/bin/postgres", "-D", "/data/data"]

