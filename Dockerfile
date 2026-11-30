FROM python:trixie

COPY --chmod=755 switch.sh provision.sh /root/
COPY --chmod=755 startup.sh /usr/local/sbin/
RUN startup.sh
CMD ["sleep", "3650d"]
