/* Host-side firmware logic simulation; no physical bus or hardware access. */
#include <stdint.h>
#include <stdio.h>
#include <string.h>
static uint8_t checksum(const uint8_t *p, size_t n){uint8_t x=0;for(size_t i=0;i<n;i++)x^=p[i];return x;}
static int can_valid(uint32_t id, const uint8_t *p, size_t n){return id==0x123u && n==3 && checksum(p,2)==p[2];}
static int sensor_alarm(const int *samples,size_t n){int total=0;for(size_t i=0;i<n;i++)total+=samples[i];return n>0 && total>(int)n*70;}
static int motor(int obstacle,int requested){return obstacle?0:(requested>100?100:requested<0?0:requested);}
int main(int argc,char **argv){if(argc!=2)return 2;
 if(!strcmp(argv[1],"ecu")){uint8_t frame[]={80,1,81};int good=can_valid(0x123,frame,3);frame[2]^=1;int bad=can_valid(0x123,frame,3);printf("{\"valid_frame\":%d,\"corrupt_frame\":%d,\"diagnostic_code\":\"P0562\"}\n",good,bad);return good&&!bad?0:1;}
 if(!strcmp(argv[1],"sensor")){int a[]={40,42,39,41},b[]={80,85,79,83};printf("{\"normal_alarm\":%d,\"hot_alarm\":%d,\"samples\":[80,85,79,83]}\n",sensor_alarm(a,4),sensor_alarm(b,4));return !sensor_alarm(a,4)&&sensor_alarm(b,4)?0:1;}
 if(!strcmp(argv[1],"robot")){printf("{\"normal_pwm\":%d,\"obstacle_pwm\":%d}\n",motor(0,120),motor(1,80));return motor(0,120)==100&&motor(1,80)==0?0:1;}
 if(!strcmp(argv[1],"terminal")){uint8_t p[]={2,3,1};printf("{\"frame_valid\":%d,\"synthetic_only\":true}\n",can_valid(0x123,p,3));return can_valid(0x123,p,3)?0:1;}
 return 2;}
